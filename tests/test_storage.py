import hashlib
import json
import sqlite3
from contextlib import closing

import duckdb
import pyarrow.parquet as pq
import pytest

from aas_data.config import Settings
from aas_data.foundation import smoke_check
from aas_data.schemas import BronzeManifest
from aas_data.storage import connect_operations, write_bronze


def test_smoke_persists_readable_stores_and_can_repeat(tmp_path, monkeypatch, fixtures_path):
    monkeypatch.setenv("AAS_DATA_ROOT", str(tmp_path))
    settings = Settings.from_environment()
    result = smoke_check(settings, fixtures_path)
    assert smoke_check(settings, fixtures_path) == result

    bronze = BronzeManifest.model_validate_json((settings.bronze / "d001.json").read_bytes())
    bundle = json.loads((fixtures_path / "d001.json").read_bytes())
    malformed = json.loads((fixtures_path / "employee_malformed.json").read_bytes())
    assert bronze.payload == {"source_bundle": bundle, "malformed_employee_fixture": malformed}
    canonical = json.dumps(
        bronze.payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    assert result["bronze_sha256"] == bronze.content_sha256 == hashlib.sha256(canonical).hexdigest()

    table = pq.read_table(settings.silver / "employees.parquet")
    ids = ["EMP001", "EMP002", "EMP003"]
    assert table.column("employee_id").to_pylist() == ids
    assert table.schema.field("observed_at").type.tz == "UTC"
    assert table.schema.names == [
        "employee_id", "scenario", "dataset_version", "role_id", "role_version",
        "source_id", "source_version", "effective_at", "observed_at",
    ]

    with duckdb.connect(str(settings.duckdb_path), read_only=True) as connection:
        assert connection.execute(
            "SELECT employee_id FROM employees ORDER BY employee_id"
        ).fetchall() == [(employee_id,) for employee_id in ids]
    assert result["duckdb_scenarios"] == {"onboarding": 1, "promotion": 1, "stack_shift": 1}

    with closing(connect_operations(settings.sqlite_path)) as connection:
        assert connection.execute(
            "SELECT employee_id FROM employee_index ORDER BY employee_id"
        ).fetchall() == [(employee_id,) for employee_id in ids]
        assert connection.execute(
            "SELECT name, definition_version FROM feature_definitions ORDER BY name"
        ).fetchall() == [
            ("fitment", "fd001"), ("skill_gaps", "fd001"), ("weekly_learning_hours", "fd001")
        ]
        assert connection.execute("SELECT count(*) FROM feature_snapshots").fetchone()[0] == 0
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            connection.execute(
                "INSERT INTO feature_snapshots VALUES (?, ?, ?, ?, ?)",
                ("EMP004", "f004", "d001", "2027-01-04T09:00:00+05:30", "{}"),
            )
    assert result["sqlite_employees"] == result["sqlite_feature_definitions"] == 3


def test_bronze_rejects_conflicting_version_without_overwriting(tmp_path):
    write_bronze(tmp_path, "d001", {"records": [1]})
    path = tmp_path / "d001.json"
    original = path.read_bytes()
    with pytest.raises(ValueError, match="already exists"):
        write_bronze(tmp_path, "d001", {"records": [2]})
    assert path.read_bytes() == original
    assert list(tmp_path.iterdir()) == [path]


def test_bronze_rejects_unsafe_version(tmp_path):
    with pytest.raises(ValueError, match="pattern"):
        write_bronze(tmp_path, "../d001", {})
    assert not list(tmp_path.iterdir())
