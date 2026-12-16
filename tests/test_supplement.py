"""Opt-in supplement verification over the existing storage and API pipeline."""

import json
from contextlib import closing
from datetime import datetime
from secrets import token_urlsafe

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("qdrant_client")
pytest.importorskip("sentence_transformers")
from fastapi.testclient import TestClient
from huggingface_hub import try_to_load_from_cache
from qdrant_client import QdrantClient

from aas_data.api import create_app, parse_clients
from aas_data.config import Settings
from aas_data.retrieval import MODEL_ID, MODEL_REVISION, load_model
from aas_data.service import Bootstrap, DataService
from aas_data.supplement import BASELINE, CUTOFF, SUPPLEMENT, load_supplement

ORIGINAL = {"EMP001", "EMP002", "EMP003"}
EXTRA = {"EMP005", "EMP006", "EMP007"}
BASE_CUTOFF = "2027-01-04T09:00:00+05:30"


@pytest.fixture(scope="module")
def model():
    cached = try_to_load_from_cache(MODEL_ID, "model.safetensors", revision=MODEL_REVISION)
    if not isinstance(cached, str):
        pytest.skip("cache the pinned MiniLM model for the supplement integration tests")
    return load_model()


@pytest.fixture
def demo(tmp_path, project_root, model):
    data = project_root / "data"
    sources = data / "synthetic"
    service = DataService(Settings(tmp_path / "runtime"), Bootstrap(
        sources / "d001.json", data / "documents", sources / "employee_malformed.json",
        datetime.fromisoformat(BASE_CUTOFF),
    ))
    service.model = model
    service.start()
    return service, sources / "d002_supplement.json"


def rows(service, query):
    with service.db() as db:
        return db.execute(query).fetchall()


def point_ids(service, version):
    release = service.release(version)
    index = service.settings.data_root / "vectors" / version / release.index_version
    with closing(QdrantClient(path=str(index))) as client:
        points, _ = client.scroll("documents", limit=100, with_payload=False)
        assert client.count("documents", exact=True).count == len(points)
    return {point.id for point in points}


def test_opt_in_replays_without_replacing_baseline(demo):
    service, supplement = demo
    assert service.release().version == BASELINE
    baseline_rows = rows(service, "SELECT * FROM feature_snapshots WHERE dataset_version='d001'")
    baseline_index = point_ids(service, BASELINE)
    bronze = service.settings.bronze / "batches" / "d001.json"
    baseline_input = bronze.read_bytes()

    first = load_supplement(service, supplement)
    assert set(first["new_employees"]) == EXTRA
    assert first["accepted_employees"] == len(ORIGINAL | EXTRA)
    assert first["quarantined_employees"][0]["employee_id"] == "EMP004"
    assert len(first["quarantined_employees"]) == 1
    assert service.release().version == SUPPLEMENT
    all_snapshots = rows(service, "SELECT * FROM feature_snapshots ORDER BY dataset_version, employee_id")
    silver = service.batch(SUPPLEMENT).database
    timestamps = (silver.stat().st_mtime_ns, bronze.stat().st_mtime_ns)
    index = point_ids(service, SUPPLEMENT)
    assert len(index) == first["document_chunks"]
    assert len(index) > len(baseline_index)

    replay = load_supplement(service, supplement)
    assert replay == {**first, "status": "replayed"}
    assert rows(service, "SELECT * FROM feature_snapshots ORDER BY dataset_version, employee_id") == all_snapshots
    assert point_ids(service, SUPPLEMENT) == index
    assert point_ids(service, BASELINE) == baseline_index
    assert rows(service, "SELECT * FROM feature_snapshots WHERE dataset_version='d001'") == baseline_rows
    assert (silver.stat().st_mtime_ns, bronze.stat().st_mtime_ns) == timestamps
    assert bronze.read_bytes() == baseline_input
    service.activate(BASELINE, "restore-test")
    assert set(service.batch(service.release().version).employee_ids(CUTOFF)) == ORIGINAL


def test_scenario_pairs_differ_from_existing_rules(demo):
    service, supplement = demo
    load_supplement(service, supplement)
    batch = service.batch(SUPPLEMENT)
    cases = {item.context.employee_id: item for item in batch.offline(CUTOFF)}
    old, new = (cases[key].context for key in ("EMP001", "EMP005"))
    assert new.features.fitment > old.features.fitment
    assert len(new.features.skill_gaps) < len(old.features.skill_gaps)
    assert new.features.weekly_learning_hours < old.features.weekly_learning_hours

    old, new = (cases[key].context for key in ("EMP002", "EMP006"))
    assert new.features.fitment < old.features.fitment
    assert new.features.promotion_gap != old.features.promotion_gap
    assert new.features.feedback_severity > old.features.feedback_severity

    old, new = (cases[key].context for key in ("EMP003", "EMP007"))
    assert new.features.fitment > old.features.fitment
    assert new.features.stack_delta != old.features.stack_delta
    assert new.capacity.deadline < old.capacity.deadline
    assert new.features.urgency == "high"
    assert len({cases[employee].context.feature_version for employee in EXTRA}) == len(EXTRA)


def test_restart_serves_all_six_with_existing_employee_scopes(demo):
    service, supplement = demo
    load_supplement(service, supplement)
    restarted = DataService(service.settings, service.bootstrap)
    restarted.model = service.model
    tokens = {name: token_urlsafe(32) for name in ("operator", "application", "reader")}
    clients = parse_clients(json.dumps({
        name: {"role": name, "token": token, "employees": scope}
        for (name, token), scope in zip(tokens.items(), ([], sorted(ORIGINAL | EXTRA), ["EMP005"]), strict=True)
    }))
    headers = {name: {"Authorization": f"Bearer {token}"} for name, token in tokens.items()}
    with TestClient(create_app(restarted, clients)) as api:
        assert api.get("/api/v1/health").status_code == 200
        assert restarted.release().version == SUPPLEMENT
        corpus = restarted.batch(SUPPLEMENT).approved_chunks()
        for employee in sorted(ORIGINAL | EXTRA):
            route = f"/api/v1/employees/{employee}/context"
            context = api.get(route, headers=headers["application"], params={"as_of": CUTOFF.isoformat()})
            assert context.status_code == 200
            assert context.json()["dataset_version"] == SUPPLEMENT
            retrieval = api.post(
                "/api/v1/retrieve", headers=headers["application"],
                json={"employee_id": employee, "query": "Describe the employee's work and next checkpoint",
                      "as_of": CUTOFF.isoformat(), "top_k": 10},
            )
            assert retrieval.status_code == 200
            returned = {item["source_id"] for item in retrieval.json()["documents"]}
            allowed = {row["source_id"] for row in corpus if row["employee_id"] in (None, employee)}
            owned = {row["source_id"] for row in corpus if row["employee_id"] == employee}
            assert returned <= allowed and returned & owned
        assert api.get("/api/v1/employees/EMP005/context").status_code == 401
        assert api.get("/api/v1/employees/EMP006/context", headers=headers["reader"]).status_code == 403
        assert api.post("/api/v1/retrieve", headers=headers["reader"],
                        json={"employee_id": "EMP007", "query": "PoC"}).status_code == 403
        assert api.get("/api/v1/employees/EMP004/context", headers=headers["operator"]).status_code == 409
