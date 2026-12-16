"""Record and cross-source quality checks for a full input batch."""

import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from graphlib import CycleError, TopologicalSorter
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import TypeAdapter, ValidationError

from aas_data.contracts import ValidationIssue
from aas_data.schemas import (
    Availability,
    CompetencyMatrix,
    Document,
    Employee,
    Feedback,
    Identifier,
    JobDescription,
    Resume,
    RubricTemplate,
    SourceMetadata,
    TrainingModule,
    WorkloadSignal,
)

from .documents import extract_text, skill_statements
from .privacy import mask_text

MODELS = {
    "employees": Employee,
    "resumes": Resume,
    "job_descriptions": JobDescription,
    "competency_matrices": CompetencyMatrix,
    "feedback": Feedback,
    "rubric_templates": RubricTemplate,
    "catalogue": SourceMetadata,
    "training_modules": TrainingModule,
    "availability": Availability,
    "workload_signals": WorkloadSignal,
    "documents": Document,
}
EMPLOYEE_DATA = {"employees", "resumes", "feedback", "availability", "workload_signals", "documents"}
ID = TypeAdapter(Identifier)
REFERENCE_FIELDS = {
    "employee_id", "role_id", "role_version", "current_role_id", "current_role_version",
    "catalogue_version", "module_id", "rubric_template_id", "rubric_template_version",
    "prerequisites", "source_id", "version",
}


def safe_id(value: Any) -> str | None:
    if isinstance(value, str) and mask_text(value) == value:
        try:
            return ID.validate_python(value)
        except ValidationError:
            pass
    return None


@dataclass
class IntakeRow:
    category: str
    ordinal: int
    raw: Any
    data: Any = None
    issues: list[ValidationIssue] = field(default_factory=list)
    document_bytes: bytes | None = None
    text: str | None = None
    reconciliation: list[dict] = field(default_factory=list)

    def reject(self, code: str, field_name: str) -> None:
        issue = ValidationIssue(code=code, field=field_name)
        if issue not in self.issues:
            self.issues.append(issue)

    @property
    def employee_id(self) -> str | None:
        if self.category in EMPLOYEE_DATA and isinstance(self.raw, dict):
            return safe_id(self.raw.get("employee_id"))
        return None

    @property
    def raw_source(self) -> object:
        if isinstance(self.raw, dict):
            return self.raw if self.category == "catalogue" else self.raw.get("source")
        return None

    @property
    def source_key(self) -> tuple[str, str] | None:
        source = self.raw_source
        if isinstance(source, dict):
            source_id, version = safe_id(source.get("source_id")), safe_id(source.get("version"))
            if source_id and version:
                return source_id, version
        return None


def parse_record(row: IntakeRow, encoded: bytes) -> None:
    model = MODELS[row.category]
    try:
        row.data = model.model_validate_json(encoded, strict=True)
    except ValidationError as error:
        for detail in error.errors(include_url=False, include_context=False, include_input=False):
            location = detail["loc"]
            top = location[0] if location else "record"
            name = top if top in model.model_fields else "record"
            if row.category == "employees" and name == "role_version" and (
                not isinstance(row.raw, dict) or row.raw.get("role_version") in (None, "")
            ):
                row.reject("MISSING_JD_VERSION", "role_version")
            elif row.category == "training_modules" and name == "rubric_template_version" and (
                not isinstance(row.raw, dict) or row.raw.get("rubric_template_version") in (None, "")
            ):
                row.reject("MISSING_RUBRIC_VERSION", name)
            else:
                row.reject("MISSING_FIELD" if detail["type"] == "missing" else "INVALID_SCHEMA", name)
        return
    for name, value in row.data.model_dump().items():
        if isinstance(value, str) and not value.strip():
            row.reject("MISSING_FIELD", name)
        if name in {"current_skills", "required_skills", "skills"}:
            if any(not skill.strip() or mask_text(skill) != skill for skill in value):
                row.reject("INVALID_SKILL_LABEL", name)
        if name in REFERENCE_FIELDS and value is not None:
            parts = value if isinstance(value, list) else [value]
            if any(safe_id(part) is None for part in parts):
                row.reject("IDENTIFIER_CONTAINS_PII", name)
    if row.source_key is None:
        row.reject("INVALID_SOURCE_ID", "source")
    if isinstance(row.data, Document) and row.document_bytes is not None:
        try:
            row.text = mask_text(extract_text(row.document_bytes))
        except ValueError as error:
            row.reject(str(error), "path")


def _available(rows: list[IntakeRow], category: str) -> list[IntakeRow]:
    return [row for row in rows if row.category == category and not row.issues]


def _reject_duplicates(rows: list[IntakeRow]) -> None:
    source_counts = Counter(row.source_key for row in rows if row.source_key)
    for row in rows:
        if source_counts[row.source_key] > 1:
            row.reject("DUPLICATE_SOURCE_RECORD", "source")
    for category, fields in (
        ("employees", ("employee_id",)),
        ("availability", ("employee_id",)),
        ("training_modules", ("module_id",)),
        ("competency_matrices", ("role_id", "role_version")),
        ("job_descriptions", ("role_id", "source.version")),
        ("rubric_templates", ("rubric_template_id", "source.version")),
    ):
        candidates = [row for row in rows if row.category == category and row.data is not None]

        def key(row: IntakeRow) -> tuple:
            return tuple(
                row.data.source.version if name == "source.version" else getattr(row.data, name)
                for name in fields
            )

        counts = Counter(key(row) for row in candidates)
        for row in candidates:
            if counts[key(row)] > 1:
                row.reject("DUPLICATE_RECORD", fields[0])


def _versions(rows: list[IntakeRow], category: str, entity_field: str, as_of: datetime):
    result = defaultdict(list)
    for row in rows:
        if row.category != category or not isinstance(row.raw, dict):
            continue
        entity = safe_id(row.raw.get(entity_field))
        if not entity:
            continue
        try:
            source = SourceMetadata.model_validate(row.raw_source)
        except ValidationError:
            continue
        if max(source.observed_at, source.effective_at) <= as_of:
            result[entity].append((source, row.data if not row.issues else None))
    return result


def _reference(row, versions, requested, field_name, reference) -> Any:
    if not any(source.version == requested for source, _ in versions):
        row.reject(f"MISSING_{reference}_VERSION", field_name)
        return None

    def key(revision):
        source, _ = revision
        return source.effective_at, source.observed_at

    newest = max(map(key, versions))
    active = [revision for revision in versions if key(revision) == newest]
    if len(active) > 1:
        row.reject(f"AMBIGUOUS_{reference}_VERSION", field_name)
    elif active[0][1] is None:
        row.reject(f"INVALID_{reference}_VERSION", field_name)
    elif active[0][0].version != requested:
        row.reject(f"OUTDATED_{reference}_VERSION", field_name)
    else:
        return active[0][1]
    return None


def _catalogue(rows, as_of):
    catalogues = _available(rows, "catalogue")
    rubric_versions = _versions(rows, "rubric_templates", "rubric_template_id", as_of)
    modules = {r.data.module_id: r for r in _available(rows, "training_modules")}
    for row in modules.values():
        module = row.data
        rubric = _reference(
            row, rubric_versions[module.rubric_template_id],
            module.rubric_template_version, "rubric_template_version", "RUBRIC",
        )
        if rubric and rubric.reviewer_role != module.reviewer_role:
            row.reject("RUBRIC_REVIEWER_MISMATCH", "reviewer_role")
        if not catalogues or module.catalogue_version != catalogues[0].data.version:
            row.reject("INVALID_CATALOGUE_VERSION", "catalogue_version")
        if module.hours <= 0:
            row.reject("INVALID_MODULE_DURATION", "hours")
        if len(set(module.prerequisites)) < len(module.prerequisites):
            row.reject("DUPLICATE_PREREQUISITE", "prerequisites")
        if set(module.prerequisites) - modules.keys():
            row.reject("UNKNOWN_PREREQUISITE", "prerequisites")

    surviving = {key for key, row in modules.items() if not row.issues}
    while surviving:
        sorter = TopologicalSorter({
            key: set(modules[key].data.prerequisites) & surviving for key in sorted(surviving)
        })
        try:
            tuple(sorter.static_order())
            break
        except CycleError as error:
            cycle = set(error.args[1])
            for key in cycle:
                modules[key].reject("CIRCULAR_PREREQUISITE", "prerequisites")
            surviving -= cycle

    while True:
        broken = {key for key in surviving if set(modules[key].data.prerequisites) - surviving}
        if not broken:
            break
        for key in broken:
            modules[key].reject("QUARANTINED_PREREQUISITE", "prerequisites")
        surviving -= broken

    skills = {skill for key in surviving for skill in modules[key].data.skills}
    return skills, bool(surviving)


def _feedback_key(text: str) -> str:
    normal = re.sub(r"[^\w ]", " ", text.casefold().replace("cannot", "can not"))
    return " ".join(re.sub(
        r"^(?:(?:can not|can|does not|does|unable to|able to|needs practice in|needs practice with)\s+)",
        "", " ".join(normal.split()),
    ).split())


def _checks_for_employee(employee, related, roles, matrices, skills, has_catalogue):
    profile = employee.data
    jd = _reference(employee, roles[profile.role_id], profile.role_version, "role_version", "JD")
    if profile.current_role_id:
        _reference(employee, roles[profile.current_role_id],
                   profile.current_role_version, "current_role_version", "JD")
    matrix = matrices.get((profile.role_id, profile.role_version))
    if matrix is None:
        employee.reject("MISSING_COMPETENCY_MATRIX", "role_version")
    if not has_catalogue:
        employee.reject("CATALOGUE_UNAVAILABLE", "catalogue")
    availability = [r for r in related if r.category == "availability" and not r.issues]
    if not availability:
        code = "INVALID_SCHEDULE" if any(r.category == "availability" for r in related) else "MISSING_SCHEDULE"
        employee.reject(code, "availability")
    for row in availability:
        schedule = row.data
        try:
            ZoneInfo(schedule.timezone)
        except (ZoneInfoNotFoundError, ValueError):
            row.reject("INVALID_SCHEDULE_TIMEZONE", "timezone")
        if schedule.deadline is not None and schedule.deadline < schedule.start_date:
            row.reject("INVALID_SCHEDULE_DEADLINE", "deadline")
        if schedule.default_hours_per_week > 168:
            row.reject("INVALID_SCHEDULE_HOURS", "default_hours_per_week")
    for row in related:
        if isinstance(row.data, WorkloadSignal) and row.data.available_learning_hours > 168:
            row.reject("INVALID_SCHEDULE_HOURS", "available_learning_hours")

    feedback = [r for r in related if r.category == "feedback" and not r.issues]
    positive = {_feedback_key(text) for r in feedback for text in r.data.positives}
    improvement = {_feedback_key(text) for r in feedback for text in r.data.improvement_areas}
    conflicts = (positive & improvement) - {""}
    for row in feedback:
        if any(_feedback_key(t) in conflicts for t in row.data.positives + row.data.improvement_areas):
            row.reject("CONFLICTING_FEEDBACK", "feedback")

    if jd and matrix:
        _reconcile(related, jd, matrix, skills)

    gate_codes = {
        "availability": "INVALID_SCHEDULE", "workload_signals": "INVALID_SCHEDULE",
        "documents": "INVALID_DOCUMENT", "feedback": "INVALID_FEEDBACK",
        "resumes": "INVALID_RESUME",
    }
    for row in related:
        if row.issues:
            for code in ("CONFLICTING_FEEDBACK", "DOCUMENT_ROLE_CONFLICT"):
                if any(issue.code == code for issue in row.issues):
                    employee.reject(code, row.category)
                    break
            else:
                employee.reject(gate_codes[row.category], row.category)


def _reconcile(related, jd, matrix, catalogue_skills):
    skills = set(matrix.data.required_skills) | catalogue_skills
    formal = skill_statements("\n".join(jd.responsibilities), skills)
    for skill, level in matrix.data.required_skills.items():
        if level:
            formal.setdefault(skill, set()).add(True)
    docs = []
    combined = defaultdict(set)
    for row in related:
        if row.text is None or row.issues or row.data.kind not in {
            "week_1_expectations", "poc_brief", "meeting_notes",
        }:
            continue
        statements = skill_statements(row.text, skills)
        docs.append((row, statements))
        for skill, values in statements.items():
            combined[skill].update(values)
    for row, statements in docs:
        if not statements:
            row.reconciliation.append({
                "skill": None, "status": "unmapped", "role_source_id": jd.source.source_id,
                "role_version": jd.source.version, "matrix_source_id": matrix.data.source.source_id,
                "matrix_version": matrix.data.source.version,
            })
        for skill, values in statements.items():
            formal_values = formal.get(skill, set())
            conflict = len(formal_values | combined[skill]) > 1
            if conflict:
                row.reject("DOCUMENT_ROLE_CONFLICT", "text")
            row.reconciliation.append({
                "skill": skill,
                "status": "conflict" if conflict else "aligned" if formal_values else "supplemental",
                "role_source_id": jd.source.source_id, "role_version": jd.source.version,
                "matrix_source_id": matrix.data.source.source_id,
                "matrix_version": matrix.data.source.version,
            })


def assess(rows: list[IntakeRow], as_of: datetime) -> None:
    _reject_duplicates(rows)
    roles = _versions(rows, "job_descriptions", "role_id", as_of)
    matrices = {(r.data.role_id, r.data.role_version): r for r in _available(rows, "competency_matrices")}
    role_versions = {(r.data.role_id, r.data.source.version) for r in _available(rows, "job_descriptions")}
    for key, row in list(matrices.items()):
        if key not in role_versions:
            row.reject("INVALID_JD_REFERENCE", "role_version")
            del matrices[key]

    skills, has_catalogue = _catalogue(rows, as_of)
    employees = _available(rows, "employees")
    employee_ids = {r.employee_id for r in rows if r.category == "employees" and r.employee_id}
    related = defaultdict(list)
    for row in rows:
        if row.category != "employees" and row.employee_id is not None:
            if row.employee_id not in employee_ids:
                row.reject("UNKNOWN_EMPLOYEE", "employee_id")
            related[row.employee_id].append(row)
    for row in employees:
        _checks_for_employee(row, related[row.employee_id], roles, matrices, skills, has_catalogue)
    passed = {r.employee_id for r in _available(rows, "employees")}
    for employee_id in employee_ids - passed:
        for row in related[employee_id]:
            if not row.issues:
                row.reject("EMPLOYEE_QUARANTINED", "employee_id")
