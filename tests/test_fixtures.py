from graphlib import TopologicalSorter

import pytest
from pydantic import ValidationError

from aas_data.schemas import Employee, SourceMetadata


def test_employee_scenarios_and_evidence(bundle):
    expected = {
        "EMP001": ("onboarding", {"interview"}),
        "EMP002": ("promotion", {"appraisal", "360"}),
        "EMP003": ("stack_shift", {"mentor"}),
    }
    assert {e.employee_id: e.scenario for e in bundle.employees} == {
        employee_id: scenario for employee_id, (scenario, _) in expected.items()
    }
    assert {r.employee_id for r in bundle.resumes} == set(expected)
    roles = {(r.role_id, r.source.version) for r in bundle.job_descriptions}
    assert {(matrix.role_id, matrix.role_version) for matrix in bundle.competency_matrices} == roles
    assert {a.employee_id for a in bundle.availability} == set(expected)
    for employee in bundle.employees:
        assert (employee.role_id, employee.role_version) in roles
        if employee.current_role_id is not None:
            assert (employee.current_role_id, employee.current_role_version) in roles
        feedback = {f.channel for f in bundle.feedback if f.employee_id == employee.employee_id}
        assert feedback == expected[employee.employee_id][1]
    assert {s.kind for s in bundle.workload_signals} == {
        "release", "approved_leave", "shift_change", "poc_milestone"
    }
    assert {s.employee_id for s in bundle.workload_signals} == set(expected)
    assert any(s.available_learning_hours == 0 for s in bundle.workload_signals)
    assert next(a for a in bundle.availability if a.employee_id == "EMP003").deadline is not None


def test_catalogue_references_and_prerequisites(bundle):
    templates = {(r.rubric_template_id, r.source.version): r for r in bundle.rubric_templates}
    modules = {module.module_id: module for module in bundle.training_modules}
    assert len(modules) == len(bundle.training_modules) == 6
    assert any(module.prerequisites for module in modules.values())
    for module in modules.values():
        assert set(module.prerequisites) <= modules.keys()
        assert module.catalogue_version == bundle.catalogue.version
        rubric = templates[module.rubric_template_id, module.rubric_template_version]
        assert rubric.reviewer_role == module.reviewer_role
    assert set(TopologicalSorter({
        m.module_id: m.prerequisites for m in modules.values()
    }).static_order()) == modules.keys()


def test_documents_exist_and_have_unique_versioned_sources(bundle, project_root):
    documents = project_root / "data" / "documents"
    assert {d.kind for d in bundle.documents} == {
        "week_1_expectations", "kt", "meeting_notes", "poc_brief", "project_delivery"
    }
    assert {d.employee_id for d in bundle.documents if d.visibility == "employee"} == {
        "EMP001", "EMP002", "EMP003"
    }
    for document in bundle.documents:
        assert (documents / document.path).read_text().strip()
    sources = [bundle.catalogue]
    for key in type(bundle).model_fields.keys() - {"dataset_version", "catalogue"}:
        sources.extend(record.source for record in getattr(bundle, key))
    identities = {(source.source_id, source.version) for source in sources}
    assert len(identities) == len(sources)


def test_intentionally_malformed_employee_fails_only_role_version(malformed):
    with pytest.raises(ValidationError) as error:
        Employee.model_validate(malformed)
    assert [(issue["loc"], issue["type"]) for issue in error.value.errors()] == [
        (("role_version",), "missing")
    ]


@pytest.mark.parametrize("skill_level", [-1, 4, "2", True])
def test_invalid_skill_levels_rejected(bundle, skill_level):
    raw = bundle.employees[0].model_dump()
    raw["current_skills"]["Python"] = skill_level
    with pytest.raises(ValidationError, match=r"current_skills\.Python"):
        Employee.model_validate(raw)


def test_temporal_metadata_requires_offset(bundle):
    source = bundle.employees[0].source.model_dump()
    source["observed_at"] = "2027-01-04T09:00:00"
    with pytest.raises(ValidationError, match="timezone"):
        SourceMetadata.model_validate(source)
