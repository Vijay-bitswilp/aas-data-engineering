"""Typed records used by the synthetic source bundle and storage layer."""

from datetime import date
from pathlib import PurePosixPath
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints
from pydantic import model_validator

Identifier = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")]
SkillLevel = Annotated[int, Field(strict=True, ge=0, le=3)]
Hours = Annotated[float, Field(ge=0, allow_inf_nan=False)]
Scenario = Literal["onboarding", "promotion", "stack_shift"]
Digest = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceMetadata(Record):
    source_id: Identifier
    version: Identifier
    effective_at: AwareDatetime
    observed_at: AwareDatetime


class SourceRecord(Record):
    source: SourceMetadata


class Employee(SourceRecord):
    employee_id: Identifier
    scenario: Scenario
    team: str
    current_role_id: Identifier | None
    current_role_version: Identifier | None
    role_id: Identifier
    role_version: Identifier
    current_skills: dict[str, SkillLevel] = Field(min_length=1)
    shift: Literal["general", "rotational"]

    @model_validator(mode="after")
    def validate_current_role_reference(self) -> "Employee":
        if (self.current_role_id is None) != (self.current_role_version is None):
            raise ValueError("current role ID and version must be provided together")
        return self


class Resume(SourceRecord):
    employee_id: Identifier
    experience_months: int = Field(ge=0)
    highlights: list[str] = Field(min_length=1)


class JobDescription(SourceRecord):
    role_id: Identifier
    title: str
    responsibilities: list[str] = Field(min_length=1)


class CompetencyMatrix(SourceRecord):
    role_id: Identifier
    role_version: Identifier
    required_skills: dict[str, SkillLevel] = Field(min_length=1)


class Feedback(SourceRecord):
    employee_id: Identifier
    channel: Literal["interview", "appraisal", "360", "mentor"]
    positives: list[str]
    improvement_areas: list[str]


class RubricTemplate(SourceRecord):
    rubric_template_id: Identifier
    title: str
    assessment_format: str
    dimensions: list[str] = Field(min_length=1)
    reviewer_role: Literal["SME", "manager"]


class TrainingModule(SourceRecord):
    module_id: Identifier
    catalogue_version: Identifier
    title: str
    skills: list[str] = Field(min_length=1)
    hours: Hours
    assessment_hours: Hours
    prerequisites: list[Identifier]
    rubric_template_id: Identifier
    rubric_template_version: Identifier
    reviewer_role: Literal["SME", "manager"]


class WeeklyOverride(Record):
    week_start: date
    hours: Hours


class Availability(SourceRecord):
    employee_id: Identifier
    timezone: str
    start_date: date
    default_hours_per_week: Hours
    deadline: date | None


class WorkloadSignal(SourceRecord):
    employee_id: Identifier
    kind: Literal["release", "approved_leave", "shift_change", "poc_milestone"]
    starts_on: date
    ends_on: date
    available_learning_hours: Hours

    @model_validator(mode="after")
    def validate_interval(self) -> "WorkloadSignal":
        if self.ends_on < self.starts_on:
            raise ValueError("workload ends_on precedes starts_on")
        return self


class Document(SourceRecord):
    employee_id: Identifier | None
    visibility: Literal["employee", "shared"]
    kind: Literal["week_1_expectations", "kt", "meeting_notes", "poc_brief", "project_delivery"]
    path: str

    @model_validator(mode="after")
    def validate_scope_and_path(self) -> "Document":
        path = PurePosixPath(self.path)
        if path.is_absolute() or ".." in path.parts or path.suffix != ".md" or "\\" in self.path:
            raise ValueError("document path must be a relative Markdown path")
        if (self.visibility == "employee") != (self.employee_id is not None):
            raise ValueError("employee visibility requires exactly one employee scope")
        return self


class SyntheticBundle(Record):
    dataset_version: Identifier
    employees: list[Employee] = Field(min_length=1)
    resumes: list[Resume]
    job_descriptions: list[JobDescription]
    competency_matrices: list[CompetencyMatrix]
    feedback: list[Feedback]
    rubric_templates: list[RubricTemplate]
    catalogue: SourceMetadata
    training_modules: list[TrainingModule]
    availability: list[Availability]
    workload_signals: list[WorkloadSignal]
    documents: list[Document]


class BronzeManifest(Record):
    dataset_version: Identifier
    content_sha256: Digest
    payload: dict
    ingested_at: AwareDatetime | None = None


class SilverEmployee(Record):
    employee_id: Identifier
    scenario: Scenario
    dataset_version: Identifier
    role_id: Identifier
    role_version: Identifier
    source_id: Identifier
    source_version: Identifier
    effective_at: AwareDatetime
    observed_at: AwareDatetime


class FeatureDefinition(Record):
    name: Identifier
    definition_version: Identifier
    value_type: Literal["number", "array", "object", "string"]
    description: str
