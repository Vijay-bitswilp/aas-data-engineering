"""Restricted intake, quarantine, audit and recoverable batch publication."""

import errno
import fcntl
import hashlib
import json
import os
import time
from base64 import b64encode
from collections import Counter
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile, TemporaryDirectory

import duckdb
from pydantic import ValidationError

from aas_data.config import Settings
from aas_data.schemas import BronzeManifest, SourceMetadata
from aas_data.storage import canonical_json, write_bronze

from .documents import read_document
from .privacy import mask_values
from .publish import build_tables
from .quality import MODELS, IntakeRow, assess, parse_record, safe_id

TRANSIENT_ERRNOS = {errno.EAGAIN, errno.EBUSY, errno.EINTR, errno.EIO, errno.ETIMEDOUT}
MAX_PUBLISH_ATTEMPTS = 3


class IngestionError(Exception):
    """A safe, machine-readable failure for the local ingestion command."""


def _sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _private_directory(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.stat().st_mode & 0o077:
        raise IngestionError("INSECURE_RUNTIME_PERMISSIONS")
    return path


def _write_private_json(path: Path, value: dict) -> None:
    with NamedTemporaryFile(dir=path.parent, prefix=".report-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(canonical_json(value) + b"\n")
            stream.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def _reject_constant(value: str):
    raise ValueError("non-JSON numeric constant")


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate JSON object key")
    return value


def _json_file(path: Path):
    data = path.read_bytes()
    try:
        value = json.loads(data, parse_constant=_reject_constant, object_pairs_hook=_unique_object)
        canonical_json(value)
    except (ValueError, UnicodeError, OverflowError):
        return data, None
    return data, value


def _intake(bundle_path: Path, employee_paths: Sequence[Path], documents: Path):
    files = []
    rows = []
    bundle_bytes, bundle = _json_file(bundle_path)
    files.append({"kind": "bundle", "sha256": _sha(bundle_bytes),
                  "content_base64": b64encode(bundle_bytes).decode("ascii")})
    bundle_valid = isinstance(bundle, dict)
    bundle = bundle if bundle_valid else {}
    for category in MODELS:
        value = bundle.get(category)
        if category == "catalogue":
            rows.append(IntakeRow(category, 0, value))
        elif isinstance(value, list):
            rows.extend(IntakeRow(category, index, item) for index, item in enumerate(value))
        else:
            row = IntakeRow(category, 0, value)
            row.reject("INVALID_SOURCE_FEED" if category in bundle else "MISSING_SOURCE_FEED", category)
            rows.append(row)
    next_employee = sum(row.category == "employees" for row in rows)
    for index, path in enumerate(employee_paths, start=next_employee):
        source, employee = _json_file(path)
        files.append({"kind": "employee", "sha256": _sha(source),
                      "content_base64": b64encode(source).decode("ascii")})
        rows.append(IntakeRow("employees", index, employee))

    for row in rows:
        if row.category == "documents" and isinstance(row.raw, dict):
            relative = row.raw.get("path")
            if isinstance(relative, str):
                path = PurePosixPath(relative)
                if not path.is_absolute() and ".." not in path.parts and "\\" not in relative:
                    try:
                        row.document_bytes = read_document(documents, relative)
                    except ValueError as error:
                        row.reject(str(error), "path")
    return bundle, bundle_valid, files, rows


def _manifest_records(rows: list[IntakeRow]) -> list[dict]:
    result = []
    for row in rows:
        info = {
            "category": row.category, "ordinal": row.ordinal,
            "source_id": row.source_key[0] if row.source_key else None,
            "source_version": row.source_key[1] if row.source_key else None,
            "record_sha256": _sha(canonical_json(row.raw)), "raw": row.raw,
        }
        if row.document_bytes is not None:
            info["document_sha256"] = _sha(row.document_bytes)
            info["document_base64"] = b64encode(row.document_bytes).decode("ascii")
        result.append(info)
    return result


def _quarantine(rows, manifest, corrects, original):
    records = []
    employees = {}
    accepted_keys = set()
    for row, raw in zip(rows, manifest.payload["records"], strict=True):
        key = (row.category, raw["source_id"])
        if not row.issues:
            if key[1]:
                accepted_keys.add(key)
            continue
        records.append({
            "category": row.category, "ordinal": row.ordinal, "employee_id": row.employee_id,
            "source_id": raw["source_id"], "source_version": raw["source_version"],
            "record_sha256": raw["record_sha256"],
            "issues": [issue.model_dump() for issue in row.issues],
        })
        if row.reconciliation:
            records[-1]["reconciliation"] = mask_values(row.reconciliation)
        if raw.get("document_sha256"):
            records[-1]["document_sha256"] = raw["document_sha256"]
        if row.category == "employees" and row.employee_id:
            entry = employees.setdefault(row.employee_id, {
                "quality_status": "quarantined", "employee_id": row.employee_id, "issues": [],
            })
            entry["issues"].extend(issue for issue in records[-1]["issues"] if issue not in entry["issues"])
    rejected_keys = {(r["category"], r["source_id"]) for r in records}
    resolved = {(r["category"], r["source_id"]) for r in original.get("records", [])}
    return {
        "dataset_version": manifest.dataset_version, "ingested_at": manifest.ingested_at.isoformat(),
        "corrects_dataset_version": corrects,
        "resolved_sources": [
            {"category": category, "source_id": source_id}
            for category, source_id in sorted((resolved & accepted_keys) - rejected_keys)
        ],
        "employees": list(employees.values()), "records": records,
    }


def _check_source_history(directory: Path, manifest: BronzeManifest, rows: list[IntakeRow]) -> None:
    receipts = [BronzeManifest.model_validate_json(path.read_bytes()) for path in directory.glob("*.json")]
    first_seen = {}
    for receipt in sorted(receipts, key=lambda item: (item.ingested_at, item.dataset_version)):
        fingerprints = {}
        for raw in receipt.payload["records"]:
            if raw["source_id"] and raw["source_version"]:
                key = raw["source_id"], raw["source_version"]
                fingerprint = raw["category"], raw["record_sha256"], raw.get("document_sha256")
                fingerprints.setdefault(key, set()).add(fingerprint)
        for key, variants in fingerprints.items():
            first_seen.setdefault(key, variants)
    for row, raw in zip(rows, manifest.payload["records"], strict=True):
        prior = first_seen.get((raw["source_id"], raw["source_version"]))
        fingerprint = raw["category"], raw["record_sha256"], raw.get("document_sha256")
        if prior and (len(prior) > 1 or fingerprint not in prior):
            row.reject("SOURCE_VERSION_CONTENT_CONFLICT", "source")


def _audit(path, dataset_version, stage, status, **details):
    event = {
        "timestamp": datetime.now(timezone.utc).isoformat(), "dataset_version": dataset_version,
        "stage": stage, "status": status, **details,
    }
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    with os.fdopen(descriptor, "ab") as stream:
        stream.write(canonical_json(event) + b"\n")


def _publish(silver, target, manifest, rows, audit):
    for attempt in range(1, MAX_PUBLISH_ATTEMPTS + 1):
        try:
            with TemporaryDirectory(dir=silver, prefix=".batch-") as staging:
                stage = Path(staging)
                counts = build_tables(stage, manifest, rows)
                _write_private_json(stage / "report.json", counts)
                os.rename(stage, target)
        except (OSError, duckdb.IOException) as error:
            transient = (
                error.errno in TRANSIENT_ERRNOS if isinstance(error, OSError)
                else "lock" in str(error).casefold()
            )
            if not transient or attempt == MAX_PUBLISH_ATTEMPTS:
                raise IngestionError("PUBLICATION_FAILED") from None
            audit("publish", "retry", attempt=attempt, error_code="TRANSIENT_PUBLICATION_ERROR")
            time.sleep(0.05 * attempt)
        except duckdb.Error:
            raise IngestionError("PUBLICATION_FAILED") from None
        else:
            audit("publish", "completed", attempt=attempt, **counts)
            return counts
    raise AssertionError("unreachable publication result")


def ingest_batch(
    settings: Settings, bundle: Path, documents: Path, *,
    employee_files: Sequence[Path] = (), dataset_version: str | None = None,
    as_of: datetime | None = None, corrects: str | None = None, correlation_id: str | None = None,
) -> dict:
    """Publish one full input batch; corrections use a new dataset and updated source versions."""
    if dataset_version is not None and not safe_id(dataset_version):
        raise IngestionError("INVALID_DATASET_VERSION")
    if as_of is not None and as_of.utcoffset() is None:
        raise IngestionError("INVALID_AS_OF")
    if corrects is not None and not safe_id(corrects):
        raise IngestionError("INVALID_CORRECTION_BATCH")

    restricted = _private_directory(settings.data_root / "ingestion")
    bronze = _private_directory(settings.bronze / "batches")
    quarantine = _private_directory(settings.data_root / "quarantine")
    silver = _private_directory(settings.silver / "batches")
    audit_file = restricted / "audit.jsonl"

    with (restricted / "writer.lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        version = dataset_version

        def audit(stage, status, **details):
            if correlation_id is not None:
                details["correlation_id"] = correlation_id
            _audit(audit_file, version, stage, status, **details)

        stage = "intake"
        started = time.monotonic()
        try:
            raw, bundle_valid, files, rows = _intake(bundle, employee_files, documents)
            version = version or safe_id(raw.get("dataset_version"))
            if not version:
                raise IngestionError("INVALID_DATASET_VERSION")
            if not bundle_valid:
                rows[0].reject("MALFORMED_BUNDLE", "record")
            observations = []
            if as_of is None:
                for row in rows:
                    try:
                        observations.append(SourceMetadata.model_validate(row.raw_source).observed_at)
                    except ValidationError:
                        continue
            cutoff = as_of or max(observations, default=datetime(1970, 1, 1, tzinfo=timezone.utc))
            previous = {}
            if corrects:
                prior_report = quarantine / f"{corrects}.json"
                if corrects == version or not prior_report.is_file():
                    raise IngestionError("UNKNOWN_CORRECTION_BATCH")
                previous = json.loads(prior_report.read_bytes())
                if not previous["records"]:
                    raise IngestionError("CORRECTION_BATCH_HAS_NO_QUARANTINE")
            audit("intake", "completed", input_files=len(files), input_records=len(rows))
            stage = "bronze"
            payload = {
                "inputs": files, "records": _manifest_records(rows),
                "quality_as_of": cutoff.isoformat(), "corrects_dataset_version": corrects,
            }
            try:
                manifest = write_bronze(bronze, version, payload, ingested_at=datetime.now(timezone.utc))
            except ValueError:
                raise IngestionError("BATCH_VERSION_CONFLICT") from None
            audit("bronze", "completed", input_records=len(rows))
            report_path = quarantine / f"{version}.json"
            target = silver / version
            if target.is_dir():
                report = json.loads(report_path.read_bytes())
                counts = json.loads((target / "report.json").read_bytes())
                status = "replayed"
                audit("ingest", status)
            else:
                stage = "quality"
                for row in rows:
                    parse_record(row, canonical_json(row.raw))
                _check_source_history(bronze, manifest, rows)
                assess(rows, cutoff)
                report = _quarantine(rows, manifest, corrects, previous)
                _write_private_json(report_path, report)
                issue_counts = dict(Counter(i["code"] for r in report["records"] for i in r["issues"]))
                audit(
                    "quality", "completed", quarantined_records=len(report["records"]), issues=issue_counts,
                    accepted_by_category=dict(Counter(row.category for row in rows if not row.issues)),
                    quarantined_by_category=dict(Counter(row.category for row in rows if row.issues)),
                )
                stage = "publish"
                counts = _publish(silver, target, manifest, rows, audit)
                status = "published"
                audit("ingest", status, duration_ms=round((time.monotonic() - started) * 1000))
            return {
                "dataset_version": version, "status": status, **counts,
                "quarantined_records": len(report["records"]),
                "quarantined_employees": report["employees"],
                "resolved_sources": len(report["resolved_sources"]),
            }
        except IngestionError as error:
            audit(stage, "failed", error_code=str(error))
            raise
        except (OSError, ValueError, RuntimeError) as error:
            audit(stage, "failed", error_code="BATCH_IO_OR_STORAGE_ERROR")
            raise IngestionError("BATCH_IO_OR_STORAGE_ERROR") from error
