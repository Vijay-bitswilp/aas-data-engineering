"""Append-only capacity events shared by batch and online feature readers."""

import json
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from aas_data.storage import connect_operations

EVENT_SQL = """
CREATE TABLE IF NOT EXISTS availability_events (
    event_id TEXT PRIMARY KEY,
    employee_id TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    event_version TEXT NOT NULL UNIQUE,
    overrides_json TEXT NOT NULL CHECK(json_valid(overrides_json)),
    response_json TEXT NOT NULL CHECK(json_valid(response_json))
);
CREATE INDEX IF NOT EXISTS availability_time ON availability_events(employee_id, occurred_at);
"""


def time_key(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("Timestamp must include a timezone offset")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def events_at(database: Path, employee_id: str, cutoff: datetime) -> list[dict]:
    if not database.is_file():
        return []
    with closing(connect_operations(database)) as connection:
        exists = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'availability_events'"
        ).fetchone()
        if not exists:
            return []
        rows = connection.execute("""
            SELECT event_id, event_version, occurred_at, overrides_json
            FROM availability_events WHERE employee_id = ? AND occurred_at <= ?
            ORDER BY occurred_at, event_id
        """, (employee_id, time_key(cutoff))).fetchall()
    return [
        {"source_id": event_id, "version": version, "occurred_at": at, "overrides": json.loads(values)}
        for event_id, version, at, values in rows
    ]
