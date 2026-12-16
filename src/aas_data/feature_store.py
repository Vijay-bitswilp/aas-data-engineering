"""Point-in-time DuckDB inputs and versioned SQLite feature snapshots."""

import hashlib
import json
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from pydantic import TypeAdapter

from aas_data.availability import events_at
from aas_data.config import Settings
from aas_data.contracts import EmployeeContext
from aas_data.features import (
    DEFINITIONS, FEATURE_METADATA, RULES_VERSION, EvidenceUnavailable, Snapshot, transform,
)
from aas_data.schemas import Identifier
from aas_data.storage import SQLITE_SCHEMA, canonical_json, connect_operations

FEATURE_INPUTS = (
    "employees", "job_descriptions", "competency_matrices", "feedback", "catalogue",
    "training_modules", "rubric_templates", "availability", "workload_signals", "documents",
)
SCOPED = """((visibility = 'shared' AND employee_id IS NULL)
             OR (visibility = 'employee' AND employee_id = ?))"""

FEATURE_SQL = """
CREATE TABLE IF NOT EXISTS feature_datasets (
    dataset_version TEXT PRIMARY KEY REFERENCES datasets(dataset_version),
    curated_sha256 TEXT NOT NULL CHECK (length(curated_sha256) = 64)
);
CREATE TABLE IF NOT EXISTS feature_definition_metadata (
    name TEXT NOT NULL,
    definition_version TEXT NOT NULL,
    inputs_json TEXT NOT NULL CHECK (json_valid(inputs_json)),
    PRIMARY KEY (name, definition_version),
    FOREIGN KEY (name, definition_version) REFERENCES feature_definitions(name, definition_version)
);
CREATE TABLE IF NOT EXISTS feature_snapshot_metadata (
    employee_id TEXT NOT NULL,
    feature_version TEXT NOT NULL,
    calculation_version TEXT NOT NULL,
    metadata_json TEXT NOT NULL CHECK (json_valid(metadata_json)),
    PRIMARY KEY (employee_id, feature_version),
    FOREIGN KEY (employee_id, feature_version)
        REFERENCES feature_snapshots(employee_id, feature_version)
);
CREATE INDEX IF NOT EXISTS feature_cutoff_idx
    ON feature_snapshots(employee_id, dataset_version, as_of);
"""


def cutoff_utc(as_of: datetime) -> datetime:
    if as_of.utcoffset() is None:
        raise ValueError("as_of must include a timezone offset")
    return as_of.astimezone(timezone.utc)


def _query(connection, sql, args=()):
    cursor = connection.execute(sql, args)
    fields = [field[0] for field in cursor.description]
    return [dict(zip(fields, values, strict=True)) for values in cursor.fetchall()]


@dataclass(frozen=True)
class SilverBatch:
    settings: Settings
    version: str

    def __post_init__(self) -> None:
        TypeAdapter(Identifier).validate_python(self.version)

    @property
    def database(self) -> Path:
        return self.settings.silver / "batches" / self.version / "olap.duckdb"

    def connect(self):
        if not self.database.is_file():
            raise EvidenceUnavailable("Published Silver dataset not found")
        return duckdb.connect(str(self.database), read_only=True)

    def employee_ids(self, as_of: datetime) -> list[str]:
        cutoff = cutoff_utc(as_of)
        with self.connect() as connection:
            rows = connection.execute(
                """SELECT employee_id FROM employees
                   WHERE dataset_version = ? AND effective_at <= ? AND observed_at <= ?
                   ORDER BY employee_id""",
                [self.version, cutoff, cutoff],
            ).fetchall()
        return [row[0] for row in rows]

    def _calculate(self, connection, employee_id: str, as_of: datetime, pending_event=None) -> Snapshot:
        cutoff = cutoff_utc(as_of)
        rows = _query(connection, f"""
            WITH latest AS (
                SELECT * FROM records
                WHERE dataset_version = ? AND category IN (SELECT unnest(?))
                  AND observed_at <= ? AND (effective_at <= ? OR category = 'workload_signals')
                QUALIFY row_number() OVER (
                    PARTITION BY category, source_id
                    ORDER BY effective_at DESC, observed_at DESC, source_version DESC
                ) = 1
            )
            SELECT category, source_id, source_version, effective_at, observed_at, record_sha256, data_json
            FROM latest WHERE {SCOPED}
            ORDER BY category, source_id, source_version
        """, [self.version, list(FEATURE_INPUTS), cutoff, cutoff, employee_id])
        records = defaultdict(list)
        for row in rows:
            row["data"] = json.loads(row.pop("data_json"))
            records[row["category"]].append(row)
        if not records["employees"]:
            raise EvidenceUnavailable("Accepted employee not found at cutoff")

        reconciliations = _query(connection, """
            SELECT source_id, source_version, skill, status, role_source_id,
                   role_version, matrix_source_id, matrix_version
            FROM document_reconciliation
            WHERE dataset_version = ? AND employee_id = ? AND effective_at <= ? AND observed_at <= ?
            ORDER BY source_id, source_version, skill
        """, [self.version, employee_id, cutoff, cutoff])
        chunks = _query(connection, """
            SELECT source_id, source_version, text
            FROM document_chunks
            WHERE dataset_version = ? AND employee_id = ? AND visibility = 'employee'
              AND type = 'week_1_expectations' AND effective_at <= ? AND observed_at <= ?
            ORDER BY chunk_id
        """, [self.version, employee_id, cutoff, cutoff])
        passages = defaultdict(list)
        for row in chunks:
            passages[row["source_id"], row["source_version"]].append(row["text"])
        events = events_at(self.settings.sqlite_path, employee_id, cutoff)
        if pending_event is not None:
            events.append(pending_event)
        return transform(self.version, cutoff, records, reconciliations, {
            key: " ".join(parts) for key, parts in passages.items()
        }, events)

    def online(self, employee_id: str, as_of: datetime, *, pending_event=None) -> Snapshot:
        with self.connect() as connection:
            return self._calculate(connection, employee_id, as_of, pending_event)

    def offline(self, as_of: datetime) -> list[Snapshot]:
        employees = self.employee_ids(as_of)
        with self.connect() as connection:
            return [self._calculate(connection, employee_id, as_of) for employee_id in employees]

    def approved_chunks(self) -> list[dict]:
        with self.connect() as connection:
            return _query(connection, """
                SELECT c.* FROM document_chunks AS c
                JOIN records AS r ON r.dataset_version = c.dataset_version
                     AND r.source_id = c.source_id AND r.source_version = c.source_version
                     AND r.visibility = c.visibility AND r.employee_id IS NOT DISTINCT FROM c.employee_id
                     AND r.record_sha256 = c.record_sha256 AND r.category = 'documents'
                     AND r.effective_at = c.effective_at AND r.observed_at = c.observed_at
                     AND json_extract_string(r.data_json, '$.kind') = c.type
                WHERE c.dataset_version = ? AND (
                    (c.visibility = 'shared' AND c.employee_id IS NULL)
                    OR (c.visibility = 'employee' AND EXISTS (
                        SELECT 1 FROM employees e
                        WHERE e.employee_id = c.employee_id AND e.dataset_version = c.dataset_version
                    ))
                )
                ORDER BY c.chunk_id
            """, [self.version])


@dataclass(frozen=True)
class FeatureStore:
    batch: SilverBatch

    def persist(self, connection, snapshots: list[Snapshot]) -> None:
        """Write rows inside the caller's transaction after schema initialization."""
        with self.batch.database.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
        connection.execute("INSERT INTO datasets VALUES (?, ?) ON CONFLICT DO NOTHING",
                           (self.batch.version, digest))
        connection.execute("INSERT INTO feature_datasets VALUES (?, ?) ON CONFLICT DO NOTHING",
                           (self.batch.version, digest))
        existing = connection.execute("SELECT curated_sha256 FROM feature_datasets WHERE dataset_version = ?",
                                      (self.batch.version,)).fetchone()[0]
        if existing != digest:
            raise ValueError("Curated dataset changed without a new dataset version")
        connection.executemany(
            "INSERT INTO feature_definitions VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
            [(d.name, d.definition_version, d.value_type, d.description) for d in DEFINITIONS],
        )
        connection.executemany(
            "INSERT INTO feature_definition_metadata VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
            [(name, RULES_VERSION, canonical_json(inputs.split(", ")).decode())
             for name, (_, inputs, _) in FEATURE_METADATA.items()],
        )
        for item in snapshots:
            c = item.context
            connection.execute("INSERT INTO employee_index VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                               (c.employee_id, c.dataset_version, c.scenario, c.role_version))
            connection.execute(
                "INSERT INTO feature_snapshots VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                (c.employee_id, c.feature_version, c.dataset_version,
                 cutoff_utc(c.as_of).isoformat(timespec="microseconds"),
                 canonical_json(c.model_dump(mode="json")).decode()),
            )
            connection.execute(
                "INSERT INTO feature_snapshot_metadata VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                (c.employee_id, c.feature_version, RULES_VERSION,
                 canonical_json(item.metadata).decode()),
            )

    def materialize(self, as_of: datetime) -> list[Snapshot]:
        snapshots = self.batch.offline(as_of)
        with closing(connect_operations(self.batch.settings.sqlite_path)) as connection:
            connection.executescript(SQLITE_SCHEMA + FEATURE_SQL)
            with connection:
                self.persist(connection, snapshots)
        return snapshots

    def get(self, employee_id: str, as_of: datetime, rules_version: str = RULES_VERSION) -> Snapshot | None:
        limit = cutoff_utc(as_of).isoformat(timespec="microseconds")
        database = self.batch.settings.sqlite_path
        if not database.is_file():
            return None
        with closing(connect_operations(database)) as connection:
            if not connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'feature_snapshot_metadata'"
            ).fetchone():
                return None
            row = connection.execute("""
                SELECT f.context_json, m.metadata_json
                FROM feature_snapshots f
                JOIN feature_snapshot_metadata m USING (employee_id, feature_version)
                WHERE f.employee_id = ? AND f.dataset_version = ? AND f.as_of <= ?
                  AND m.calculation_version = ?
                ORDER BY f.as_of DESC, f.feature_version DESC
                LIMIT 1
            """, (employee_id, self.batch.version, limit, rules_version)).fetchone()
        return Snapshot(EmployeeContext.model_validate_json(row[0]), json.loads(row[1])) if row else None
