import json

import pytest

from aas_data.contracts import EmployeeContext, QuarantinedRecord
from aas_data.schemas import Employee


@pytest.mark.parametrize(
    ("employee_id", "scenario", "feature_version", "fitment", "module_ids"),
    [
        ("EMP001", "onboarding", "f001", 0.4444, ["M01", "M02"]),
        ("EMP002", "promotion", "f002", 0.625, ["M03", "M04"]),
        ("EMP003", "stack_shift", "f003", 0.4444, ["M05", "M06"]),
    ],
)
def test_context_shape_and_source_consistency(
    project_root, bundle, employee_id, scenario, feature_version, fitment, module_ids
):
    path = project_root / "mock" / f"context_{scenario}.json"
    raw = json.loads(path.read_bytes())
    context = EmployeeContext.model_validate(raw)
    assert context.model_dump(mode="json") == raw
    assert (context.employee_id, context.scenario, context.feature_version) == (
        employee_id, scenario, feature_version
    )
    assert context.dataset_version == bundle.dataset_version
    assert context.catalogue_version == bundle.catalogue.version
    employee = next(e for e in bundle.employees if e.employee_id == employee_id)
    assert context.role_version == employee.role_version
    assert context.features.current_skills == employee.current_skills
    matrix = next(m for m in bundle.competency_matrices if m.role_version == employee.role_version)
    assert context.features.required_skills == matrix.required_skills
    assert context.features.fitment == fitment
    availability = next(a for a in bundle.availability if a.employee_id == employee_id)
    assert context.capacity.default_hours_per_week == availability.default_hours_per_week
    assert context.capacity.deadline == availability.deadline
    assert context.features.weekly_learning_hours == availability.default_hours_per_week
    assert [module.module_id for module in context.catalogue] == module_ids
    for module in context.catalogue:
        reference = next(m for m in bundle.training_modules if m.module_id == module.module_id)
        assert module.model_dump() == reference.model_dump(
            exclude={"source", "rubric_template_version", "catalogue_version"}
        )
        assert set(module.prerequisites) <= set(module_ids)
    source_records = [
        bundle.catalogue,
        *(row.source for row in bundle.job_descriptions),
        *(row.source for row in bundle.documents if row.employee_id in (employee_id, None)),
        *(row.source for row in bundle.workload_signals if row.employee_id == employee_id),
    ]
    versions = {(s.source_id, s.version) for s in source_records if s.observed_at <= context.as_of}
    assert {(s.source_id, s.version) for s in context.sources} <= versions
    if scenario == "onboarding":
        assert raw["features"]["unsaid_delta"] == ["container deployment"]
        assert raw["features"]["promotion_gap"] is None and raw["features"]["stack_delta"] == []
        assert raw["sources"] == [
            {"source_id": "JD001", "version": "jd001"},
            {"source_id": "CAT001", "version": "cat001"},
        ]
    elif scenario == "promotion":
        assert raw["features"]["promotion_gap"] == {"Data Modelling": 2, "Mentoring": 1}
        assert raw["features"]["stack_delta"] == []
    else:
        assert raw["features"]["promotion_gap"] is None
        assert raw["features"]["stack_delta"] == ["Kubernetes", "OpenTelemetry"]
        assert raw["capacity"]["overrides"] == [{"week_start": "2027-01-18", "hours": 3}]


def test_quarantine_fixture_matches_handoff(project_root, malformed):
    raw = json.loads((project_root / "mock" / "ingest_quarantined.json").read_bytes())
    assert QuarantinedRecord.model_validate(raw).model_dump(mode="json") == raw
    assert raw == {
        "quality_status": "quarantined",
        "employee_id": malformed["employee_id"],
        "issues": [{"code": "MISSING_JD_VERSION", "field": "role_version"}],
    }
    assert "role_version" in Employee.model_fields and "role_version" not in malformed
