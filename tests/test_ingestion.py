"""Phase 2 batch and recovery checks against real published artifacts."""

import errno
import json
import shutil
from base64 import b64decode
from copy import deepcopy
from datetime import datetime
from hashlib import sha256

import duckdb
import pyarrow.parquet as pq
import pytest

from aas_data.config import Settings
from aas_data.ingestion import pipeline
from aas_data.ingestion.pipeline import IngestionError, ingest_batch
from aas_data.schemas import BronzeManifest


@pytest.fixture
def inputs(tmp_path, project_root):
    documents = tmp_path / "documents"
    shutil.copytree(project_root / "data" / "documents", documents)
    fixtures = project_root / "data" / "synthetic"
    return (
        Settings(tmp_path / "runtime"), tmp_path / "bundle.json", documents,
        json.loads((fixtures / "d001.json").read_bytes()), fixtures / "employee_malformed.json",
    )


def run(inputs, **options):
    settings, bundle, docs, raw, malformed = inputs
    bundle.write_text(json.dumps(raw), encoding="utf-8")
    return ingest_batch(settings, bundle, docs, employee_files=(malformed,), **options)


def load_report(settings, version="d001"):
    return json.loads((settings.data_root / "quarantine" / f"{version}.json").read_bytes())


def rows(settings, table, version="d001"):
    return pq.read_table(settings.silver / "batches" / version / f"{table}.parquet").to_pylist()


def issue_codes(report, category, source_id):
    return {
        issue["code"]
        for row in report["records"] if row["category"] == category and row["source_id"] == source_id
        for issue in row["issues"]
    }


def test_ingestion_publishes_each_valid_case_with_provenance(inputs, project_root):
    settings, _, docs, raw, _ = inputs
    result = run(inputs)
    mock = json.loads((project_root / "mock" / "ingest_quarantined.json").read_bytes())
    assert result == {
        "dataset_version": "d001", "status": "published", "accepted_employees": 3,
        "accepted_records": 45, "document_chunks": 5, "reconciliations": 4,
        "quarantined_records": 1, "quarantined_employees": [mock], "resolved_sources": 0,
    }
    assert load_report(settings)["employees"] == [mock]
    assert {r["employee_id"] for r in rows(settings, "employees")} == {"EMP001", "EMP002", "EMP003"}
    records = rows(settings, "records")
    assert {record["category"] for record in records} == set(raw) - {"dataset_version"}
    assert all(record["employee_id"] != "EMP004" for record in records)
    assert all(record["ingested_at"].utcoffset().total_seconds() == 0 for record in records)
    assert {r["visibility"] for r in rows(settings, "document_chunks")} == {"employee", "shared"}
    reconciliations = rows(settings, "document_reconciliation")
    assert any(
        r["source_id"] == "DOC001" and r["skill"] == "Docker"
        and r["role_source_id"] == "JD001" and r["matrix_source_id"] == "CM001"
        and r["status"] == "aligned" for r in reconciliations
    )
    bronze = settings.bronze / "batches" / "d001.json"
    manifest = BronzeManifest.model_validate_json(bronze.read_bytes())
    source = next(r for r in manifest.payload["records"] if r["source_id"] == "DOC001")
    original = (docs / "week_1_expectations.md").read_bytes()
    assert b64decode(source["document_base64"]) == original
    assert source["document_sha256"] == sha256(original).hexdigest()
    assert next(r for r in records if r["source_id"] == "DOC001")["record_sha256"] == source["record_sha256"]
    db = settings.silver / "batches" / "d001" / "olap.duckdb"
    with duckdb.connect(str(db), read_only=True) as connection:
        assert connection.execute("SELECT count(*) FROM records").fetchone() == (45,)
        assert connection.execute("SELECT count(*) FROM document_chunks WHERE employee_id = 'EMP004'").fetchone() == (0,)
    for path in (bronze, bronze.parent, settings.data_root / "quarantine" / "d001.json",
                 settings.data_root / "ingestion" / "audit.jsonl"):
        assert path.stat().st_mode & 0o077 == 0


def test_replay_does_not_republish_and_modified_batch_is_rejected(inputs):
    settings, _, _, raw, _ = inputs
    run(inputs)
    target = settings.silver / "batches" / "d001" / "olap.duckdb"
    receipt = settings.bronze / "batches" / "d001.json"
    first = (target.stat().st_mtime_ns, receipt.read_bytes())
    assert run(inputs)["status"] == "replayed"
    raw["employees"][0]["team"] = "Changed synthetic team"
    with pytest.raises(IngestionError, match="BATCH_VERSION_CONFLICT"):
        run(inputs)
    assert first == (target.stat().st_mtime_ns, receipt.read_bytes())


def test_stale_jd_and_rubric_versions_and_temporal_cutoff(inputs):
    settings, _, _, raw, _ = inputs
    for category, source_id, version in (
        ("job_descriptions", "JD001", "jd006"),
        ("rubric_templates", "RT011", "rt002"),
    ):
        newest = deepcopy(next(x for x in raw[category] if x["source"]["source_id"] == source_id))
        newest["source"].update(
            version=version, effective_at="2027-01-01T09:00:00+05:30",
            observed_at="2027-01-02T09:00:00+05:30",
        )
        raw[category].append(newest)
    run(inputs, as_of=datetime.fromisoformat("2027-01-04T09:00:00+05:30"))
    report = load_report(settings)
    assert "OUTDATED_JD_VERSION" in issue_codes(report, "employees", "HR001")
    assert "OUTDATED_RUBRIC_VERSION" in issue_codes(report, "training_modules", "TM011")
    assert "QUARANTINED_PREREQUISITE" in issue_codes(report, "training_modules", "TM021")
    assert run(inputs, dataset_version="d002",
               as_of=datetime.fromisoformat("2026-12-31T09:00:00+05:30"))["accepted_employees"] == 3


@pytest.mark.parametrize("mode", ["missing", "hours", "timezone", "deadline"])
def test_schedule_quality_routes_employee_and_excludes_own_records(inputs, mode):
    settings, _, _, raw, _ = inputs
    entry = raw["availability"][0]
    if mode == "missing":
        raw["availability"].pop(0)
    elif mode == "hours":
        entry["default_hours_per_week"] = "six"
    elif mode == "timezone":
        entry["timezone"] = "Invalid/TestZone"
    else:
        entry["deadline"] = "2027-01-03"
    assert run(inputs)["accepted_employees"] == 2
    assert ("MISSING_SCHEDULE" if mode == "missing" else "INVALID_SCHEDULE") in issue_codes(
        load_report(settings), "employees", "HR001"
    )
    assert not any(r["employee_id"] == "EMP001" for r in rows(settings, "records"))
    assert not any(r["employee_id"] == "EMP001" for r in rows(settings, "document_chunks"))


def test_conflicting_feedback_is_quarantined(inputs):
    settings, _, _, raw, _ = inputs
    interview = raw["feedback"][0]
    interview["positives"] = ["Can operate Docker"]
    interview["improvement_areas"] = ["Cannot operate Docker"]
    assert run(inputs)["accepted_employees"] == 2
    report = load_report(settings)
    assert issue_codes(report, "feedback", "FB001") == {"CONFLICTING_FEEDBACK"}
    assert issue_codes(report, "employees", "HR001") == {"CONFLICTING_FEEDBACK"}


@pytest.mark.parametrize(("content", "code"), [
    (b"\xff broken UTF-8", "MALFORMED_DOCUMENT"),
    (b"  \n ", "EMPTY_DOCUMENT"),
    (b"The PoC must not use Kubernetes.", "DOCUMENT_ROLE_CONFLICT"),
])
def test_documents_quarantine_and_keep_raw_provenance(inputs, content, code):
    settings, _, docs, _, _ = inputs
    (docs / "observability_poc.md").write_bytes(content)
    assert run(inputs)["accepted_employees"] == 2
    record = next(r for r in load_report(settings)["records"] if r["source_id"] == "DOC004")
    assert code in {issue["code"] for issue in record["issues"]}
    assert record["document_sha256"] == sha256(content).hexdigest()
    assert "DOC004" not in {r["source_id"] for r in rows(settings, "document_chunks")}
    if code == "DOCUMENT_ROLE_CONFLICT":
        assert record["reconciliation"][0]["role_source_id"] == "JD005"
        assert record["reconciliation"][0]["status"] == "conflict"


def test_invalid_module_references_duplicates_and_cycles(inputs):
    settings, _, _, raw, _ = inputs
    modules = {m["module_id"]: m for m in raw["training_modules"]}
    modules["M01"]["prerequisites"] = ["M02"]
    modules["M03"]["prerequisites"] = ["UNKNOWN"]
    modules["M05"].pop("rubric_template_version")
    modules["M06"]["prerequisites"] = ["M05", "M05"]
    run(inputs)
    report = load_report(settings)
    assert "CIRCULAR_PREREQUISITE" in issue_codes(report, "training_modules", "TM011")
    assert "CIRCULAR_PREREQUISITE" in issue_codes(report, "training_modules", "TM021")
    assert "UNKNOWN_PREREQUISITE" in issue_codes(report, "training_modules", "TM031")
    assert "QUARANTINED_PREREQUISITE" in issue_codes(report, "training_modules", "TM041")
    assert "MISSING_RUBRIC_VERSION" in issue_codes(report, "training_modules", "TM051")
    assert "DUPLICATE_PREREQUISITE" in issue_codes(report, "training_modules", "TM061")
    assert not any(r["category"] == "training_modules" for r in rows(settings, "records"))


def test_duplicate_and_invalid_type_are_gated_without_raw_error_values(inputs):
    settings, _, _, raw, _ = inputs
    raw["employees"].append(deepcopy(raw["employees"][0]))
    raw["employees"][1]["current_skills"]["Python"] = "3"
    raw["employees"][2].pop("team")
    result = run(inputs)
    assert result["accepted_employees"] == 0
    report = load_report(settings)
    assert {"DUPLICATE_RECORD", "DUPLICATE_SOURCE_RECORD"} <= issue_codes(report, "employees", "HR001")
    assert "INVALID_SCHEMA" in issue_codes(report, "employees", "HR002")
    assert "MISSING_FIELD" in issue_codes(report, "employees", "HR003")
    assert rows(settings, "employees") == []


def test_pii_canaries_are_absent_from_silver_audit_and_summary(inputs):
    settings, _, docs, raw, _ = inputs
    pii = ("synthetic.person@example.test", "+91 98765 43210", "ABCTY1234D", "1111 2222 3333",
           "Cedar Testing Address", "Entire private feedback note", "Canary Candidate Name")
    raw["resumes"][0]["highlights"].extend([f"Contact {pii[0]} or {pii[1]}", f"PAN: {pii[2]}"])
    raw["feedback"][0]["positives"].append(pii[5])
    with (docs / "week_1_expectations.md").open("a", encoding="utf-8") as evidence:
        evidence.write(f"\nFull name: {pii[6]}\nAddress: {pii[4]}\nTest ID {pii[3]}\n")
    result = run(inputs)
    assert result["accepted_employees"] == 3
    curated = json.dumps([rows(settings, name) for name in (
        "employees", "records", "document_chunks", "document_reconciliation",
    )], default=str)
    assert "[REDACTED]" in curated
    audit = (settings.data_root / "ingestion" / "audit.jsonl").read_text()
    assert all(value not in curated + audit + json.dumps(result) for value in pii)
    bronze = json.loads((settings.bronze / "batches" / "d001.json").read_text())
    assert pii[0] in json.dumps(bronze["payload"]["records"])
    assert pii[6] in b64decode(next(
        r["document_base64"] for r in bronze["payload"]["records"] if r["source_id"] == "DOC001"
    )).decode()


def test_correction_retains_history_and_requires_a_new_source_version(inputs):
    settings, _, _, raw, malformed = inputs
    run(inputs)
    fixed = json.loads(malformed.read_bytes())
    fixed["role_version"] = "jd001"
    raw["employees"].append(fixed)
    baseline = deepcopy(raw["availability"][0])
    baseline.update(employee_id="EMP004")
    baseline["source"]["source_id"] = "AV004"
    raw["availability"].append(baseline)
    bundle_path = inputs[1]
    bundle_path.write_text(json.dumps(raw))
    bad = ingest_batch(settings, bundle_path, inputs[2], dataset_version="d002", corrects="d001")
    assert bad["accepted_employees"] == 3
    assert "SOURCE_VERSION_CONTENT_CONFLICT" in issue_codes(load_report(settings, "d002"), "employees", "HR004")
    again = ingest_batch(settings, bundle_path, inputs[2], dataset_version="d003", corrects="d001")
    assert again["accepted_employees"] == 3
    fixed["source"]["version"] = "hr002"
    bundle_path.write_text(json.dumps(raw))
    repaired = ingest_batch(settings, bundle_path, inputs[2], dataset_version="d004", corrects="d001")
    assert repaired["accepted_employees"] == 4 and repaired["resolved_sources"] == 1
    assert load_report(settings, "d001")["employees"][0]["employee_id"] == "EMP004"
    assert load_report(settings, "d004")["resolved_sources"] == [{"category": "employees", "source_id": "HR004"}]


def test_transient_retry_and_failed_publication_recovery(inputs, monkeypatch):
    settings = inputs[0]
    real_build = pipeline.build_tables
    attempts = []

    def failing(staging, manifest, rows):
        attempts.append(manifest.ingested_at)
        (staging / "incomplete.txt").write_text("simulated partial output")
        raise OSError(errno.EIO, "private detail must stay out of audit")

    monkeypatch.setattr(pipeline, "build_tables", failing)
    monkeypatch.setattr(pipeline.time, "sleep", lambda _: None)
    with pytest.raises(IngestionError, match="PUBLICATION_FAILED"):
        run(inputs)
    assert len(attempts) == pipeline.MAX_PUBLISH_ATTEMPTS
    assert not list((settings.silver / "batches").iterdir())
    assert load_report(settings)["employees"][0]["employee_id"] == "EMP004"
    audit = (settings.data_root / "ingestion" / "audit.jsonl").read_text()
    assert '"status":"retry"' in audit and '"status":"failed"' in audit
    assert "private detail" not in audit

    def retry_once(staging, manifest, rows):
        if len(attempts) == pipeline.MAX_PUBLISH_ATTEMPTS:
            return failing(staging, manifest, rows)
        assert manifest.ingested_at == attempts[0]
        return real_build(staging, manifest, rows)

    monkeypatch.setattr(pipeline, "build_tables", retry_once)
    assert run(inputs)["status"] == "published"
    assert not list((settings.silver / "batches").glob(".batch-*"))
    assert run(inputs)["status"] == "replayed"


def test_invalid_new_jd_does_not_fall_back_to_old_version(inputs):
    settings, _, _, raw, _ = inputs
    invalid = deepcopy(raw["job_descriptions"][0])
    invalid["source"].update(
        version="jd006", effective_at="2027-01-01T09:00:00+05:30",
        observed_at="2027-01-02T09:00:00+05:30",
    )
    invalid.pop("responsibilities")
    raw["job_descriptions"].append(invalid)
    assert run(inputs)["accepted_employees"] == 2
    assert "INVALID_JD_VERSION" in issue_codes(load_report(settings), "employees", "HR001")
    accepted = rows(settings, "records")
    assert not any(r["source_id"] == "JD001" and r["source_version"] == "jd006" for r in accepted)


def test_supplemental_requirement_has_provenance_without_changing_role(inputs):
    settings, _, docs, _, _ = inputs
    with (docs / "week_1_expectations.md").open("a", encoding="utf-8") as notes:
        notes.write("\nThe team also requests OpenTelemetry practice for the local API.\n")
    assert run(inputs)["accepted_employees"] == 3
    assert any(
        r["skill"] == "OpenTelemetry" and r["status"] == "supplemental"
        and r["role_source_id"] == "JD001"
        for r in rows(settings, "document_reconciliation")
    )
    employee_jd = next(r for r in rows(settings, "records") if r["source_id"] == "JD001")
    assert "OpenTelemetry" not in employee_jd["data_json"]


def test_invalid_bundle_bytes_are_preserved_without_treating_nan_as_null(inputs):
    settings, bundle, docs, _, _ = inputs
    original = b'{"dataset_version":"bad001","employees":NaN}'
    bundle.write_bytes(original)
    result = ingest_batch(settings, bundle, docs, dataset_version="bad001")
    receipt = BronzeManifest.model_validate_json(
        (settings.bronze / "batches" / "bad001.json").read_bytes()
    )
    assert b64decode(receipt.payload["inputs"][0]["content_base64"]) == original
    assert result["accepted_records"] == 0
    codes = {issue["code"] for row in load_report(settings, "bad001")["records"] for issue in row["issues"]}
    assert "MALFORMED_BUNDLE" in codes


def test_private_storage_refuses_existing_shared_directory(inputs):
    settings = inputs[0]
    bronze = settings.bronze / "batches"
    bronze.mkdir(parents=True)
    bronze.chmod(0o755)
    with pytest.raises(IngestionError, match="INSECURE_RUNTIME_PERMISSIONS"):
        run(inputs)
    assert not list(bronze.iterdir())
