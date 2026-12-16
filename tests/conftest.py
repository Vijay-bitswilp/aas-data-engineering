import json
from pathlib import Path

import pytest

from aas_data.schemas import SyntheticBundle

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def project_root() -> Path:
    return PROJECT_ROOT


@pytest.fixture(scope="session")
def fixtures_path() -> Path:
    return PROJECT_ROOT / "data" / "synthetic"


@pytest.fixture(scope="session")
def bundle(fixtures_path: Path) -> SyntheticBundle:
    return SyntheticBundle.model_validate_json((fixtures_path / "d001.json").read_bytes())


@pytest.fixture(scope="session")
def malformed(fixtures_path: Path) -> dict:
    return json.loads((fixtures_path / "employee_malformed.json").read_bytes())


@pytest.fixture
def feature_batch(tmp_path, project_root):
    from aas_data.config import Settings
    from aas_data.feature_store import SilverBatch
    from aas_data.ingestion.pipeline import ingest_batch

    settings = Settings(tmp_path / "runtime")
    fixtures = project_root / "data" / "synthetic"
    ingest_batch(
        settings, fixtures / "d001.json", project_root / "data" / "documents",
        employee_files=(fixtures / "employee_malformed.json",),
    )
    return SilverBatch(settings, "d001")
