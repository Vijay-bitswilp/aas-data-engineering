"""Local storage primitives shared by the smoke check and batch ingestion."""

import hashlib
import json
import os
import sqlite3
from collections.abc import Sequence
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import TypeAdapter

from aas_data.schemas import BronzeManifest, FeatureDefinition, Identifier, SilverEmployee

SILVER_EMPLOYEE_SCHEMA = pa.schema(
    [
        pa.field("employee_id", pa.string(), nullable=False),
        pa.field("scenario", pa.string(), nullable=False),
        pa.field("dataset_version", pa.string(), nullable=False),
        pa.field("role_id", pa.string(), nullable=False),
        pa.field("role_version", pa.string(), nullable=False),
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("source_version", pa.string(), nullable=False),
        pa.field("effective_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("observed_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS datasets (
    dataset_version TEXT PRIMARY KEY,
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64)
);
CREATE TABLE IF NOT EXISTS employee_index (
    employee_id TEXT NOT NULL,
    dataset_version TEXT NOT NULL REFERENCES datasets(dataset_version),
    scenario TEXT NOT NULL CHECK (scenario IN ('onboarding', 'promotion', 'stack_shift')),
    role_version TEXT NOT NULL,
    PRIMARY KEY (employee_id, dataset_version)
);
CREATE TABLE IF NOT EXISTS feature_definitions (
    name TEXT NOT NULL,
    definition_version TEXT NOT NULL,
    value_type TEXT NOT NULL,
    description TEXT NOT NULL,
    PRIMARY KEY (name, definition_version)
);
CREATE TABLE IF NOT EXISTS feature_snapshots (
    employee_id TEXT NOT NULL,
    feature_version TEXT NOT NULL,
    dataset_version TEXT NOT NULL,
    as_of TEXT NOT NULL,
    context_json TEXT NOT NULL CHECK (json_valid(context_json)),
    PRIMARY KEY (employee_id, feature_version),
    FOREIGN KEY (employee_id, dataset_version)
        REFERENCES employee_index(employee_id, dataset_version)
);
"""


def canonical_json(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def write_bronze(
    directory: Path, dataset_version: str, payload: dict[str, Any], *,
    ingested_at: datetime | None = None,
) -> BronzeManifest:
    version = TypeAdapter(Identifier).validate_python(dataset_version)
    manifest = BronzeManifest(
        dataset_version=version,
        content_sha256=hashlib.sha256(canonical_json(payload)).hexdigest(),
        payload=payload,
        ingested_at=ingested_at,
    )
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = directory / f"{version}.json"
    encoded = canonical_json(manifest.model_dump(mode="json", exclude_none=True)) + b"\n"
    with NamedTemporaryFile(dir=directory, prefix=".bronze-", delete=False) as stream:
        staging_path = Path(stream.name)
        try:
            stream.write(encoded)
            stream.close()
            try:
                os.link(staging_path, path)
            except FileExistsError:
                existing = BronzeManifest.model_validate_json(path.read_bytes())
                if existing.content_sha256 != manifest.content_sha256 or existing.payload != payload:
                    raise ValueError(f"Bronze dataset version already exists: {version}") from None
                return existing
        finally:
            staging_path.unlink(missing_ok=True)
    return manifest


def write_silver_employees(path: Path, employees: Sequence[SilverEmployee]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame.from_records(
        [employee.model_dump() for employee in employees],
        columns=SILVER_EMPLOYEE_SCHEMA.names,
    )
    for column in ("effective_at", "observed_at"):
        frame[column] = pd.to_datetime(frame[column], utc=True)
    table = pa.Table.from_pandas(
        frame, schema=SILVER_EMPLOYEE_SCHEMA, preserve_index=False
    )
    with NamedTemporaryFile(dir=path.parent, prefix=".silver-", delete=False) as stream:
        staging_path = Path(stream.name)
        try:
            pq.write_table(table, stream)
            stream.close()
            os.replace(staging_path, path)
        finally:
            staging_path.unlink(missing_ok=True)


def publish_employee_analytics(database: Path, parquet: Path) -> dict[str, int]:
    database.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "CREATE OR REPLACE TABLE employees AS SELECT * FROM read_parquet(?)",
            [str(parquet)],
        )
        counts = connection.execute(
            "SELECT scenario, count(*) FROM employees GROUP BY scenario ORDER BY scenario"
        ).fetchall()
    return dict(counts)


def connect_operations(database: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(database)
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def seed_operations(
    database: Path,
    manifest: BronzeManifest,
    employees: Sequence[SilverEmployee],
    definitions: Sequence[FeatureDefinition],
) -> tuple[int, int]:
    database.parent.mkdir(parents=True, exist_ok=True)
    with closing(connect_operations(database)) as connection, connection:
        connection.executescript(SQLITE_SCHEMA)
        connection.execute(
            "INSERT INTO datasets VALUES (?, ?) ON CONFLICT DO NOTHING",
            (manifest.dataset_version, manifest.content_sha256),
        )
        stored_digest = connection.execute(
            "SELECT content_sha256 FROM datasets WHERE dataset_version = ?",
            (manifest.dataset_version,),
        ).fetchone()[0]
        if stored_digest != manifest.content_sha256:
            raise ValueError(f"SQLite dataset version already exists: {manifest.dataset_version}")
        connection.executemany(
            "INSERT INTO employee_index VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
            [
                (e.employee_id, e.dataset_version, e.scenario, e.role_version)
                for e in employees
            ],
        )
        connection.executemany(
            "INSERT INTO feature_definitions VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
            [(d.name, d.definition_version, d.value_type, d.description) for d in definitions],
        )
        employee_count = connection.execute(
            "SELECT count(*) FROM employee_index WHERE dataset_version = ?",
            (manifest.dataset_version,),
        ).fetchone()[0]
        registry_count = connection.execute("SELECT count(*) FROM feature_definitions").fetchone()[0]
    return employee_count, registry_count
