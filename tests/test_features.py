"""Feature parity, scope, reproducibility and point-in-time tests."""

import json
import sqlite3
from contextlib import closing
from datetime import datetime

import duckdb
import pytest

from aas_data.contracts import EmployeeContext
from aas_data.feature_store import FeatureStore
from aas_data.features import RULES_VERSION, EvidenceUnavailable, skill_metrics

AS_OF = datetime.fromisoformat("2027-01-04T09:00:00+05:30")


def test_skill_metric_handles_hand_calculations_and_boundary_conditions():
    assert skill_metrics({"Python": 3, "FastAPI": 1}, {"Python": 3, "FastAPI": 3, "Docker": 2}) == (
        {"Docker": 2, "FastAPI": 2}, 0.4444
    )
    assert skill_metrics({"Docker": 3}, {"Docker": 1, "Optional": 0}) == ({}, 1.0)
    assert skill_metrics({}, {"Optional": 0}) == ({}, 0.0)
    assert skill_metrics({}, {}) == ({}, 0.0)


def test_contract_mock_parity_for_three_computed_contexts(feature_batch, project_root):
    snapshots = feature_batch.offline(AS_OF)
    assert [s.context.employee_id for s in snapshots] == ["EMP001", "EMP002", "EMP003"]
    for snapshot in snapshots:
        context = snapshot.context
        generated = context.model_dump(mode="json")
        assert EmployeeContext.model_validate(generated) == context
        mock = json.loads((project_root / "mock" / f"context_{context.scenario}.json").read_bytes())
        assert generated["feature_version"].startswith("f-")
        mock["feature_version"] = generated["feature_version"]
        mock["features"]["skill_gaps"].sort(key=lambda gap: gap["skill"])
        assert generated == mock
        sample = project_root / "samples" / "phase3" / f"context_{context.employee_id}.json"
        assert EmployeeContext.model_validate_json(sample.read_bytes()) == context
    first, second, third = snapshots
    assert first.metadata["feedback_strengths"] == {"interview": 1}
    assert second.metadata["feedback_strengths"] == {"appraisal": 1, "360": 1}
    assert third.metadata["high_workload_windows"][0]["source_id"] == "WL004"
    assert first.metadata["catalogue_prerequisites"] == ["M01", "M02"]
    assert {"HR001", "CM001", "DOC001", "AV001", "RT011"} <= {
        ref["source_id"] for ref in first.metadata["provenance"]
    }
    assert all(
        {"category", "effective_at", "observed_at", "record_sha256"} <= ref.keys()
        for ref in first.metadata["provenance"]
    )


def test_batch_online_stored_parity_rerun_and_cutoff(feature_batch):
    store = FeatureStore(feature_batch)
    early = datetime.fromisoformat("2027-01-04T03:30:00+00:00")
    later = datetime.fromisoformat("2027-01-12T12:00:00+05:30")
    first = store.materialize(AS_OF)
    assert store.materialize(early) == first
    newest = store.materialize(later)
    for snapshot in first:
        employee = snapshot.context.employee_id
        assert snapshot == feature_batch.online(employee, early) == store.get(employee, AS_OF)
    for snapshot in newest:
        employee = snapshot.context.employee_id
        assert snapshot == store.get(employee, later)
    assert first[0].context.feature_version != newest[0].context.feature_version
    assert first[0].context.capacity.overrides == []
    assert [o.hours for o in newest[0].context.capacity.overrides] == [1.5, 1.5]
    assert store.get("EMP004", later) is None
    assert store.get("EMP001", early, rules_version="unpublished") is None
    assert store.get("EMP001", datetime.fromisoformat("2027-01-04T03:29:59+00:00")) is None
    with pytest.raises(EvidenceUnavailable, match="Accepted employee"):
        feature_batch.online("EMP004", AS_OF)
    with closing(sqlite3.connect(feature_batch.settings.sqlite_path)) as db:
        assert db.execute("SELECT count(*) FROM feature_snapshots").fetchone() == (6,)
        assert db.execute(
            "SELECT count(*) FROM feature_definitions WHERE definition_version = ?", (RULES_VERSION,)
        ).fetchone() == (13,)
        assert db.execute("SELECT count(*) FROM feature_datasets").fetchone() == (1,)
        assert json.loads(db.execute(
            "SELECT inputs_json FROM feature_definition_metadata WHERE name = 'fitment'"
        ).fetchone()[0]) == ["employees", "competency_matrices"]


def _add_row(db, src, version, template, category, effective, observed, data):
    db.execute("""
        INSERT INTO records
        SELECT dataset_version, ?, ?, ?::TIMESTAMPTZ, ?::TIMESTAMPTZ, ingested_at,
               record_sha256, ?, employee_id, visibility, ?
        FROM records WHERE source_id = ?
    """, [src, version, effective, observed, category, json.dumps(data), template])


def test_leakage_temporal_and_outcome_guards(feature_batch):
    early = AS_OF
    late = datetime.fromisoformat("2027-02-05T12:00:00+05:30")
    baseline_early = feature_batch.offline(early)
    baseline_late = feature_batch.offline(late)
    prior = "2026-12-15T09:00:00+05:30"
    future = "2027-02-01T09:00:00+05:30"
    poison = {"current_skills": {"Docker": 3}, "gain": 3, "post_training_score": 100,
              "positive_count": 19, "improvement_count": 19}
    with duckdb.connect(str(feature_batch.database)) as db:
        for source, template, category in (
            ("FUTURE-PROMOTION", "HR002", "promotion_outcomes"),
            ("FUTURE-POC", "HR003", "poc_outcomes"),
            ("FINAL-SCORE", "HR001", "post_training_evaluations"),
        ):
            _add_row(db, source, "result01", template, category, future, prior, poison)
    assert feature_batch.offline(early) == baseline_early
    assert feature_batch.offline(late) == baseline_late

    with duckdb.connect(str(feature_batch.database)) as db:
        _add_row(db, "LATE-INTERVIEW", "fb002", "FB001", "feedback", prior, future,
                 {"channel": "interview", "positive_count": 4, "improvement_count": 2})
        _add_row(db, "FUTURE-APPRAISAL", "fb002", "FB002", "feedback", future, prior,
                 {"channel": "appraisal", "positive_count": 5, "improvement_count": 2})
    assert feature_batch.offline(early) == baseline_early
    late_results = feature_batch.offline(late)
    assert late_results[0].context.features.feedback_severity == 3
    assert late_results[1].context.features.feedback_severity == 3
    assert late_results[2] == baseline_late[2]


def test_fairness_controlled_shift_and_leave_change_capacity_only(feature_batch):
    cutoff = datetime.fromisoformat("2027-01-12T12:00:00+05:30")
    with_reductions = feature_batch.online("EMP002", cutoff)
    with duckdb.connect(str(feature_batch.database)) as db:
        original = db.execute("SELECT data_json FROM records WHERE source_id = 'HR002'").fetchone()
        profile = json.loads(original[0])
        assert profile["shift"] == "rotational"
        profile.update(shift="general", irrelevant_protected_group="synthetic-group")
        db.execute("UPDATE records SET data_json = ? WHERE source_id = 'HR002'", [json.dumps(profile)])
        db.execute("DELETE FROM records WHERE source_id IN ('WL002', 'WL003')")
    comparison = feature_batch.online("EMP002", cutoff)
    assert with_reductions.context.features == comparison.context.features
    assert with_reductions.metadata["feedback_strengths"] == comparison.metadata["feedback_strengths"]
    assert [o.hours for o in with_reductions.context.capacity.overrides] == [2.5, 0]
    assert comparison.context.capacity.overrides == []
    assert "synthetic-group" not in comparison.context.model_dump_json()


def test_catalogue_includes_transitive_prerequisites_with_no_independent_gap(feature_batch):
    with duckdb.connect(str(feature_batch.database)) as db:
        original = db.execute("SELECT data_json FROM records WHERE source_id = 'HR001'").fetchone()
        profile = json.loads(original[0])
        profile["current_skills"]["FastAPI"] = 3
        db.execute("UPDATE records SET data_json = ? WHERE source_id = 'HR001'", [json.dumps(profile)])
    snapshot = feature_batch.online("EMP001", AS_OF)
    assert [gap.skill for gap in snapshot.context.features.skill_gaps] == ["Docker"]
    assert [module.module_id for module in snapshot.context.catalogue] == ["M01", "M02"]
