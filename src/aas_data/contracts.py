"""Validation of the handoff context and checked-in fixture responses."""

from datetime import date
from typing import Annotated, Literal

from pydantic import AwareDatetime, Field, JsonValue

from aas_data.schemas import Hours, Identifier, Record, Scenario, SkillLevel, WeeklyOverride


class SourceReference(Record):
    source_id: Identifier
    version: Identifier


class SkillGap(Record):
    skill: str
    gap: Annotated[int, Field(strict=True, ge=1, le=3)]


class ContextFeatures(Record):
    current_skills: dict[str, SkillLevel]
    required_skills: dict[str, SkillLevel]
    skill_gaps: list[SkillGap]
    fitment: Annotated[float, Field(ge=0, le=1)]
    feedback_severity: int
    unsaid_delta: list[str]
    # Keep the handoff fields, with non-empty shapes open for team agreement.
    promotion_gap: JsonValue
    stack_delta: list[JsonValue]
    urgency: str
    weekly_learning_hours: Hours


class ContextCapacity(Record):
    timezone: str
    start_date: date
    default_hours_per_week: Hours
    overrides: list[WeeklyOverride]
    deadline: date | None


class ContextModule(Record):
    module_id: Identifier
    title: str
    skills: list[str]
    hours: Hours
    assessment_hours: Hours
    prerequisites: list[Identifier]
    rubric_template_id: Identifier
    reviewer_role: str


class EmployeeContext(Record):
    schema_version: Literal["1.0"]
    employee_id: Identifier
    scenario: Scenario
    quality_status: Literal["accepted"]
    as_of: AwareDatetime
    feature_version: Identifier
    dataset_version: Identifier
    role_version: Identifier
    catalogue_version: Identifier
    features: ContextFeatures
    capacity: ContextCapacity
    catalogue: list[ContextModule]
    sources: list[SourceReference]


class ValidationIssue(Record):
    code: str
    field: str


class QuarantinedRecord(Record):
    quality_status: Literal["quarantined"]
    employee_id: Identifier
    issues: list[ValidationIssue]


class RetrievedDocument(Record):
    source_id: Identifier
    text: str
    version: Identifier
    type: str


class RetrievalResponse(Record):
    documents: list[RetrievedDocument]
