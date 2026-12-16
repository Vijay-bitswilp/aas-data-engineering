"""FastAPI handoff for the Data Engineering prototype."""

import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import date, datetime
from secrets import compare_digest
from time import monotonic
from typing import Annotated, Literal
from uuid import uuid4

from fastapi import Depends, FastAPI, Path, Request, Security
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import AwareDatetime, BeforeValidator, Field, JsonValue, StringConstraints, model_validator
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException

from aas_data.config import Settings
from aas_data.contracts import EmployeeContext, QuarantinedRecord, RetrievalResponse, ValidationIssue
from aas_data.ingestion.quality import safe_id
from aas_data.schemas import Identifier, Record, WeeklyOverride
from aas_data.service import Bootstrap, DataService, ServiceError
from aas_data.storage import canonical_json


def iso_timestamp(value):
    if isinstance(value, datetime) or (isinstance(value, str) and "T" in value):
        return value
    raise ValueError("Use an ISO 8601 timestamp with offset")


def calendar_date(value):
    if isinstance(value, date) or (isinstance(value, str) and len(value) == 10 and value[4] == "-"):
        return value
    raise ValueError("Use an ISO calendar date")


Timestamp = Annotated[AwareDatetime, BeforeValidator(iso_timestamp)]
CalendarDate = Annotated[date, BeforeValidator(calendar_date)]


class IngestRequest(Record):
    request_id: Identifier
    # Phase 2 owns record-level validation so malformed evidence can be quarantined.
    record: dict[str, JsonValue]


class AcceptedIngest(Record):
    quality_status: Literal["accepted"]
    employee_id: Identifier
    issues: list[ValidationIssue]
    feature_version: Identifier


class RetrieveRequest(Record):
    employee_id: Identifier
    query: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1000)]
    top_k: Annotated[int, Field(strict=True, ge=1, le=20)] = 5
    as_of: Timestamp | None = None


class AvailabilityOverride(WeeklyOverride):
    week_start: CalendarDate
    hours: Annotated[float, Field(strict=True, ge=0, le=168, allow_inf_nan=False)]


class AvailabilityRequest(Record):
    event_id: Identifier
    employee_id: Identifier
    overrides: list[AvailabilityOverride] = Field(min_length=1, max_length=12)
    reason: Identifier
    occurred_at: Timestamp

    @model_validator(mode="after")
    def validate_weeks(self):
        if not safe_id(self.event_id) or not safe_id(self.reason):
            raise ValueError("Use opaque event identifiers and coded reasons")
        dates = {override.week_start for override in self.overrides}
        if len(dates) != len(self.overrides) or any(week.weekday() != 0 for week in dates):
            raise ValueError("Overrides require unique Monday dates")
        return self


class AuditRequest(Record):
    request_id: Identifier
    employee_id: Identifier | None
    stage: Literal["ingestion", "quality", "generation", "scheduling", "review", "workflow"]
    status: Literal["started", "accepted", "quarantined", "completed", "failed", "replayed", "pending", "skipped"]
    timestamp: Timestamp
    error_code: Identifier | None = None
    version: Identifier | None = None


class Health(Record):
    status: Literal["ok"]


class AuditResponse(Record):
    status: Literal["recorded"]


class ErrorDetail(Record):
    code: str
    message: str


class ErrorResponse(Record):
    error: ErrorDetail


@dataclass(frozen=True)
class Client:
    name: str
    role: str
    employees: frozenset[str]
    token: str = field(repr=False)

    def require(self, employee, action="read"):
        if self.role == "operator":
            return
        if employee not in self.employees or action == "ingest" or (
            action in {"availability", "audit"} and self.role != "application"
        ):
            raise ServiceError(403, "FORBIDDEN", "Credential lacks the required scope")


def parse_clients(raw: str) -> tuple[Client, ...]:
    try:
        definitions = json.loads(raw)
        if not isinstance(definitions, dict) or not definitions:
            raise ValueError
        clients = []
        for name, value in definitions.items():
            role, token = value["role"], value["token"]
            employees = value.get("employees", [])
            if (
                not safe_id(name) or role not in {"operator", "application", "reader"}
                or not isinstance(token, str) or len(token) < 24
                or not token.isascii() or not token.isprintable() or any(char.isspace() for char in token)
                or not isinstance(employees, list) or any(not safe_id(employee) for employee in employees)
                or any(compare_digest(token, other.token) for other in clients)
            ):
                raise ValueError
            clients.append(Client(name, role, frozenset(employees), token))
        return tuple(clients)
    except (AttributeError, TypeError, KeyError, ValueError):
        raise RuntimeError("Configure unique scoped AAS_API_KEYS_JSON bearer credentials") from None


def error_response(status, code, message):
    headers = {"WWW-Authenticate": "Bearer"} if status == 401 else {}
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message}}, headers=headers)


def create_app(service: DataService | None = None, clients: tuple[Client, ...] | None = None) -> FastAPI:
    service = service or DataService(Settings.from_environment(), Bootstrap.from_environment())
    clients = clients if clients is not None else parse_clients(os.environ.get("AAS_API_KEYS_JSON", "{}"))
    bearer = HTTPBearer(auto_error=False)

    @asynccontextmanager
    async def lifespan(app):
        try:
            await run_in_threadpool(service.start)
        except Exception:
            service.log(uuid4().hex, "startup", "failed", error_code="DATA_NOT_READY")
            app.state.ready = False
        else:
            app.state.ready = True
        yield

    api = FastAPI(title="AAS Data Engineering", version="1.0", lifespan=lifespan)
    errors = {status: {"model": ErrorResponse} for status in (401, 403, 404, 422, 503)}
    errors[409] = {"model": ErrorResponse | QuarantinedRecord}

    def authenticate(credentials: HTTPAuthorizationCredentials | None = Security(bearer)) -> Client:
        if credentials:
            for client in clients:
                if compare_digest(client.token.encode(), credentials.credentials.encode()):
                    return client
        raise ServiceError(401, "UNAUTHENTICATED", "Valid bearer credentials required")

    def ready(request: Request):
        if not getattr(request.app.state, "ready", False):
            raise ServiceError(503, "DATA_NOT_READY", "Service artifacts are unavailable")

    @api.middleware("http")
    async def correlate(request, call_next):
        start = monotonic()
        correlation = uuid4().hex
        request.state.correlation = correlation
        try:
            response = await call_next(request)
        except Exception:
            service.log(correlation, "api_error", "failed", start, error_code="INTERNAL_ERROR")
            response = error_response(500, "INTERNAL_ERROR", "Data Engineering operation failed")
        route = request.scope.get("route")
        if response.status_code >= 400:
            service.log(correlation, "http_error", "failed", start, http_status=response.status_code)
        response.headers["X-Request-ID"] = correlation
        response.headers["Cache-Control"] = "no-store"
        service.log(correlation, "api_request", "completed" if response.status_code < 400 else "failed", start,
                    method=request.method, route=getattr(route, "path", "unmatched"), http_status=response.status_code)
        return response

    @api.exception_handler(RequestValidationError)
    async def validation_error(_request, _error):
        return error_response(422, "INVALID_REQUEST", "Request fields are invalid")

    @api.exception_handler(ServiceError)
    async def service_error(request, error):
        service.log(request.state.correlation, "domain_error", "failed", error_code=error.code)
        if error.quarantine:
            return JSONResponse(status_code=error.status, content=error.quarantine)
        return error_response(error.status, error.code, error.message)

    @api.exception_handler(HTTPException)
    async def framework_error(_request, error):
        return error_response(error.status_code, "HTTP_ERROR", "HTTP request could not be handled")

    @api.get("/api/v1/health", response_model=Health, responses={503: {"model": ErrorResponse}})
    def health(request: Request):
        ready(request)
        if not service.artifacts_ready(service.release()):
            raise ServiceError(503, "DATA_NOT_READY", "Active release artifacts are unavailable")
        return {"status": "ok"}

    @api.post("/api/v1/ingest", response_model=AcceptedIngest | QuarantinedRecord, responses=errors)
    def ingest(payload: IngestRequest, request: Request, client: Client = Depends(authenticate)):
        client.require(None, "ingest")
        ready(request)
        try:
            size = len(canonical_json(payload.record))
        except (ValueError, UnicodeError):
            raise ServiceError(422, "INVALID_RECORD", "Employee record must contain valid JSON data") from None
        if not safe_id(payload.request_id) or size > 65536:
            raise ServiceError(422, "INVALID_RECORD", "Use an opaque request identifier and a record up to 64 KiB")
        return service.ingest(payload.request_id, payload.record, client.name, request.state.correlation)

    @api.get("/api/v1/employees/{employee_id}/context", response_model=EmployeeContext, responses=errors)
    def context(
        employee_id: Annotated[Identifier, Path()], request: Request,
        as_of: Timestamp | None = None, dataset_version: Identifier | None = None,
        client: Client = Depends(authenticate),
    ):
        client.require(employee_id)
        ready(request)
        return service.context(employee_id, as_of, dataset_version, request.state.correlation)

    @api.post("/api/v1/retrieve", response_model=RetrievalResponse, responses=errors)
    def retrieve(payload: RetrieveRequest, request: Request, client: Client = Depends(authenticate)):
        client.require(payload.employee_id)
        ready(request)
        return service.retrieve(payload.employee_id, payload.query, payload.as_of, payload.top_k,
                                request.state.correlation)

    @api.post("/api/v1/availability/events", response_model=EmployeeContext, responses=errors)
    def availability(payload: AvailabilityRequest, request: Request, client: Client = Depends(authenticate)):
        client.require(payload.employee_id, "availability")
        ready(request)
        return service.availability(payload, request.state.correlation)

    @api.post("/api/v1/audit", response_model=AuditResponse, responses=errors)
    def audit(payload: AuditRequest, request: Request, client: Client = Depends(authenticate)):
        client.require(payload.employee_id, "audit")
        ready(request)
        return service.audit(payload, client.name, request.state.correlation)

    return api
