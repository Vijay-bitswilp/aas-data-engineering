"""Exercise the storage foundations with checked-in synthetic data."""

import json
from pathlib import Path

from aas_data.config import Settings
from aas_data.schemas import FeatureDefinition, SilverEmployee, SyntheticBundle
from aas_data.storage import (
    publish_employee_analytics,
    seed_operations,
    write_bronze,
    write_silver_employees,
)

FEATURE_DEFINITIONS = (
    FeatureDefinition(
        name="skill_gaps", definition_version="fd001", value_type="array",
        description="Positive gaps between current and required skill levels.",
    ),
    FeatureDefinition(
        name="fitment", definition_version="fd001", value_type="number",
        description="Mean capped skill coverage across required skills.",
    ),
    FeatureDefinition(
        name="weekly_learning_hours", definition_version="fd001", value_type="number",
        description="Learning bandwidth in hours per week.",
    ),
)


def smoke_check(settings: Settings, fixtures: Path) -> dict[str, object]:
    raw_bundle = json.loads((fixtures / "d001.json").read_text(encoding="utf-8"))
    malformed = json.loads((fixtures / "employee_malformed.json").read_text(encoding="utf-8"))
    bundle = SyntheticBundle.model_validate(raw_bundle)
    manifest = write_bronze(
        settings.bronze,
        bundle.dataset_version,
        {"source_bundle": raw_bundle, "malformed_employee_fixture": malformed},
    )
    rows = [
        SilverEmployee(
            employee_id=employee.employee_id,
            scenario=employee.scenario,
            dataset_version=bundle.dataset_version,
            role_id=employee.role_id,
            role_version=employee.role_version,
            source_id=employee.source.source_id,
            source_version=employee.source.version,
            effective_at=employee.source.effective_at,
            observed_at=employee.source.observed_at,
        )
        for employee in bundle.employees
    ]
    parquet = settings.silver / "employees.parquet"
    write_silver_employees(parquet, rows)
    scenario_counts = publish_employee_analytics(settings.duckdb_path, parquet)
    employee_count, registry_count = seed_operations(
        settings.sqlite_path, manifest, rows, FEATURE_DEFINITIONS
    )
    return {
        "dataset_version": bundle.dataset_version,
        "bronze_sha256": manifest.content_sha256,
        "duckdb_scenarios": scenario_counts,
        "sqlite_employees": employee_count,
        "sqlite_feature_definitions": registry_count,
    }
