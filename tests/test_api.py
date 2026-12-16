"""Exercise the real FastAPI handoff using HTTP clients as n8n stand-ins."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from secrets import token_urlsafe

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("qdrant_client")
pytest.importorskip("sentence_transformers")
from fastapi.testclient import TestClient

from aas_data.api import create_app, parse_clients
from aas_data.config import Settings
from aas_data.contracts import EmployeeContext, RetrievalResponse
from aas_data.feature_store import FeatureStore
from aas_data.service import Bootstrap, DataService, ServiceError

BASE = "/api/v1"
EARLY = "2027-01-04T09:00:00+05:30"
EVENT_TIME = "2027-01-08T10:00:00+05:30"


@pytest.fixture(scope="module")
def real_model():
    from huggingface_hub import try_to_load_from_cache
    from aas_data.retrieval import MODEL_ID, MODEL_REVISION, load_model

    if not isinstance(try_to_load_from_cache(MODEL_ID, "model.safetensors", revision=MODEL_REVISION), str):
        pytest.skip("cache the pinned MiniLM model for API integration tests")
    return load_model()


@pytest.fixture
def service(tmp_path, project_root, real_model):
    fixtures = project_root / "data" / "synthetic"
    config = Bootstrap(fixtures / "d001.json", project_root / "data" / "documents",
                       fixtures / "employee_malformed.json", datetime.fromisoformat(EARLY))
    base = DataService(Settings(tmp_path / "runtime"), config)
    base.model = real_model
    tokens = {role: token_urlsafe(32) for role in ("operator", "application", "reader")}
    roles = {
        "operator": {"role": "operator", "employees": []},
        "application": {"role": "application", "employees": ["EMP001", "EMP002", "EMP003"]},
        "reader": {"role": "reader", "employees": ["EMP001"]},
    }
    keys = parse_clients(json.dumps({role: {**item, "token": tokens[role]} for role, item in roles.items()}))
    headers = {role: {"Authorization": f"Bearer {token}"} for role, token in tokens.items()}
    return base, keys, headers


@pytest.fixture
def api(service):
    base, keys, headers = service
    with TestClient(create_app(base, keys)) as client:
        assert client.get(f"{BASE}/health").json() == {"status": "ok"}
        yield client, base, headers


def get_context(client, employee, headers, cutoff=None, version=None):
    params = {}
    if cutoff:
        params["as_of"] = cutoff
    if version:
        params["dataset_version"] = version
    return client.get(f"{BASE}/employees/{employee}/context", params=params, headers=headers)


def event(employee="EMP001", identifier="EV001", cutoff=EVENT_TIME, hours=1.5):
    return {"event_id": identifier, "employee_id": employee, "occurred_at": cutoff,
            "reason": "release_crunch", "overrides": [{"week_start": "2027-01-11", "hours": hours}]}


def test_openapi_health_authorization_and_parity(api):
    client, base, headers = api
    assert client.get(f"{BASE}/employees/EMP001/context").status_code == 401
    assert get_context(client, "EMP002", headers["reader"]).status_code == 403
    assert get_context(client, "EMP999", headers["operator"]).status_code == 404
    quarantine = get_context(client, "EMP004", headers["operator"])
    assert quarantine.status_code == 409
    assert quarantine.json()["issues"] == [{"code": "MISSING_JD_VERSION", "field": "role_version"}]
    before = base.batch("d001").offline(datetime.fromisoformat(EARLY))
    for snapshot in before:
        response = get_context(client, snapshot.context.employee_id, headers["application"])
        assert response.status_code == 200
        assert EmployeeContext.model_validate(response.json()) == snapshot.context
        assert response.headers["x-request-id"]
    spec = client.get("/openapi.json").json()
    assert set(spec["paths"]) == {
        f"{BASE}/health", f"{BASE}/ingest", f"{BASE}/employees/{{employee_id}}/context",
        f"{BASE}/retrieve", f"{BASE}/availability/events", f"{BASE}/audit",
    }
    assert spec["components"]["securitySchemes"]["HTTPBearer"]["scheme"] == "bearer"


def test_retrieval_uses_actual_vectors_and_employee_scope(api):
    client, _, headers = api
    route = f"{BASE}/retrieve"
    payload = {"employee_id": "EMP003", "as_of": EARLY, "query": "How do I correlate traces across Kubernetes?", "top_k": 2}
    result = client.post(route, json=payload, headers=headers["application"])
    assert result.status_code == 200
    assert [d.source_id for d in RetrievalResponse.model_validate(result.json()).documents] == ["DOC004", "DOC003"]
    assert client.post(route, json=payload, headers=headers["reader"]).status_code == 403
    own = client.post(route, json={**payload, "employee_id": "EMP001"}, headers=headers["reader"])
    assert {d["source_id"] for d in own.json()["documents"]} == {"DOC001", "DOC002"}
    assert client.post(route, json={**payload, "employee_id": "EMP004"}, headers=headers["operator"]).status_code == 409
    assert client.post(route, json={**payload, "top_k": 21}, headers=headers["operator"]).status_code == 422


def test_availability_events_all_scenarios_history_parity_and_replay(api):
    client, base, headers = api
    route = f"{BASE}/availability/events"
    for i, employee in enumerate(("EMP001", "EMP002", "EMP003"), start=1):
        prior = get_context(client, employee, headers["application"], EARLY).json()
        at_event = get_context(client, employee, headers["application"], EVENT_TIME).json()
        data = event(employee, f"EV00{i}", hours=(1.5, 0, 2.5)[i - 1])
        response = client.post(route, json=data, headers=headers["application"])
        assert response.status_code == 200, response.json()
        context = response.json()
        assert context["features"] == at_event["features"]
        assert context["capacity"]["overrides"][0] == data["overrides"][0]
        assert context["feature_version"] != at_event["feature_version"]
        assert context == get_context(client, employee, headers["application"]).json()
        assert prior == get_context(client, employee, headers["application"], EARLY).json()
        assert client.post(route, json=data, headers=headers["application"]).json() == context
        assert client.post(route, json={**data, "reason": "other"}, headers=headers["application"]).status_code == 409
        replay = FeatureStore(base.batch("d001")).get(employee, datetime.fromisoformat(EVENT_TIME))
        assert replay.context == EmployeeContext.model_validate(context)
    offline = base.batch("d001").offline(datetime.fromisoformat(EVENT_TIME))
    assert [s.context for s in offline] == [
        EmployeeContext.model_validate(get_context(client, f"EMP00{i}", headers["application"]).json())
        for i in range(1, 4)
    ]
    reset = event(identifier="EV010", cutoff="2027-01-09T10:00:00+05:30", hours=6)
    result = client.post(route, json=reset, headers=headers["application"])
    assert result.status_code == 200
    assert "2027-01-11" not in [week["week_start"] for week in result.json()["capacity"]["overrides"]]
    assert client.post(route, json=event(identifier="LATE"), headers=headers["application"]).json()["error"]["code"] == "STALE_AVAILABILITY_EVENT"
    assert client.post(route, json=event(), headers=headers["reader"]).status_code == 403
    assert base.monitor()["employee_scopes_with_recurring_disruption"] == 1


def test_concurrent_event_delivery_only_writes_once(api):
    client, base, headers = api
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(client.post, f"{BASE}/availability/events", json=event(),
                               headers=headers["application"]) for _ in range(2)]
        results = [future.result() for future in futures]
    assert results[0].status_code == results[1].status_code == 200
    assert results[0].json() == results[1].json()
    with base.db() as database:
        assert database.execute("SELECT count(*) FROM availability_events").fetchone() == (1,)


def test_ingest_valid_quarantine_conflict_and_rollback(api):
    client, base, headers = api
    sample = json.loads(base.bootstrap.bundle.read_bytes())["employees"][0]
    invalid = dict(sample)
    invalid.pop("role_version")
    route = f"{BASE}/ingest"
    malformed = json.loads(base.bootstrap.malformed.read_bytes())
    body = {"request_id": "R004", "record": malformed}
    assert client.post(route, json=body, headers=headers["reader"]).status_code == 403
    assert client.post(route, json=body, headers=headers["operator"]).json()["quality_status"] == "quarantined"
    bad = client.post(route, json={"request_id": "R001-BAD", "record": invalid}, headers=headers["operator"])
    assert bad.json()["quality_status"] == "quarantined"
    assert base.release().version == "d001"
    assert get_context(client, "EMP001", headers["operator"]).status_code == 200
    body = {"request_id": "R001", "record": sample}
    accepted = client.post(route, json=body, headers=headers["operator"])
    assert accepted.status_code == 200
    assert accepted.json()["quality_status"] == "accepted"
    assert accepted.json() == client.post(route, json=body, headers=headers["operator"]).json()
    version = base.release().version
    assert version != "d001"
    assert get_context(client, "EMP001", headers["operator"]).json()["feature_version"] == accepted.json()["feature_version"]
    assert get_context(client, "EMP001", headers["operator"], EARLY, "d001").json()["dataset_version"] == "d001"
    conflict = client.post(route, json={**body, "record": {**sample, "team": "changed"}}, headers=headers["operator"])
    assert conflict.status_code == 409
    with pytest.raises(ServiceError):
        base.activate("unreleased", "test-correlation")
    base.activate("d001", "test-rollback")
    assert get_context(client, "EMP001", headers["operator"]).json()["dataset_version"] == "d001"


def test_failed_candidate_build_does_not_become_active_and_retries(api, monkeypatch):
    client, base, headers = api
    original = base.prepare

    def failure(*args, **kwargs):
        raise ServiceError(503, "INDEX_NOT_READY", "Index failed")

    monkeypatch.setattr(base, "prepare", failure)
    sample = json.loads(base.bootstrap.bundle.read_bytes())["employees"][1]
    payload = {"request_id": "R-RETRY", "record": sample}
    attempt = client.post(f"{BASE}/ingest", json=payload, headers=headers["operator"])
    assert attempt.status_code == 503
    assert base.release().version == "d001"
    monkeypatch.setattr(base, "prepare", original)
    assert client.post(f"{BASE}/ingest", json=payload, headers=headers["operator"]).json()["quality_status"] == "accepted"


def test_restart_persists_events_and_redacts_audit(service):
    base, keys, headers = service
    route = f"{BASE}/availability/events"
    secret = "synthetic.person@example.test"
    audit = {"request_id": "AUD001", "employee_id": "EMP001", "stage": "workflow",
             "status": "completed", "timestamp": EVENT_TIME, "version": "p001"}
    with TestClient(create_app(base, keys)) as client:
        stored = client.post(route, json=event(), headers=headers["application"]).json()
        result = client.post(f"{BASE}/audit", json=audit, headers=headers["application"])
        assert result.json() == {"status": "recorded"}
        assert client.post(f"{BASE}/audit", json=audit, headers=headers["application"]).json() == result.json()
        assert client.post(f"{BASE}/audit", json={**audit, "version": "p002"}, headers=headers["application"]).status_code == 409
        assert client.post(f"{BASE}/audit", json={**audit, "employee_id": "EMP004"}, headers=headers["application"]).status_code == 403
        bad = client.post(f"{BASE}/retrieve", json={"employee_id": "EMP001", "query": secret, "top_k": 0},
                          headers=headers["application"])
        assert bad.json()["error"]["code"] == "INVALID_REQUEST" and secret not in bad.text
        assert client.post(f"{BASE}/retrieve", json={"employee_id": "EMP001", "query": secret},
                           headers=headers["application"]).status_code == 200
    restarted = DataService(base.settings, base.bootstrap)
    restarted.model = base.model
    with TestClient(create_app(restarted, keys)) as client:
        assert client.get(f"{BASE}/health").status_code == 200
        assert get_context(client, "EMP001", headers["application"]).json() == stored
        assert client.post(route, json=event(), headers=headers["application"]).json() == stored
    api_audit = (base.settings.data_root / "api" / "audit.jsonl").read_text()
    ingestion_audit = (base.settings.data_root / "ingestion" / "audit.jsonl").read_text()
    assert secret not in api_audit + ingestion_audit
    assert all(key.token not in api_audit + ingestion_audit for key in keys)
    assert all(value not in api_audit for value in ("EMP001", "AUD001", "release_crunch"))
    stages = {json.loads(line)["stage"] for line in api_audit.splitlines()}
    assert {"ingestion", "quality_validation", "quarantine", "feature_generation", "vector_indexing",
            "vector_retrieval", "availability_event", "api_request", "workflow_audit", "http_error"} <= stages
    with base.db() as db:
        assert db.execute("SELECT count(*) FROM workflow_audit").fetchone() == (1,)
        row = db.execute("SELECT event_json FROM workflow_audit").fetchone()[0]
        assert "AUD001" not in row and "EMP001" not in row


def test_invalid_availability_payloads_are_rejected_without_writes(api):
    client, base, headers = api
    baseline = event()
    invalid = [
        {**baseline, "occurred_at": "2027-01-08T10:00:00"},
        {**baseline, "occurred_at": 1799373600},
        {**baseline, "overrides": [{"week_start": "2027-01-12", "hours": 1}]},
        {**baseline, "overrides": baseline["overrides"] * 2},
        {**baseline, "overrides": [{"week_start": "2027-01-11", "hours": True}]},
        {**baseline, "overrides": [{"week_start": "2027-01-11", "hours": 169}]},
        {**baseline, "overrides": [{"week_start": "2027-07-05", "hours": 1}]},
    ]
    for payload in invalid:
        result = client.post(f"{BASE}/availability/events", json=payload, headers=headers["application"])
        assert result.status_code == 422, result.json()
    with base.db() as database:
        assert database.execute("SELECT count(*) FROM availability_events").fetchone() == (0,)


def test_health_and_retrieval_report_missing_active_artifacts(api, monkeypatch):
    client, base, headers = api
    monkeypatch.setattr(base, "artifacts_ready", lambda _: False)
    response = client.get(f"{BASE}/health")
    assert response.status_code == 503
    request = {"employee_id": "EMP001", "query": "Where is practice evidence?", "as_of": EARLY}
    unavailable = client.post(f"{BASE}/retrieve", json=request, headers=headers["application"])
    assert unavailable.status_code == 503 and unavailable.json()["error"]["code"] == "INDEX_NOT_READY"
