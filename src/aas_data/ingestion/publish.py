"""Versioned Silver and DuckDB publication from validated intake rows."""

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from aas_data.schemas import BronzeManifest, SilverEmployee
from aas_data.storage import write_silver_employees

from .documents import chunks
from .privacy import mask_text, mask_values
from .quality import IntakeRow

LINEAGE = [
    ("dataset_version", pa.string()),
    ("source_id", pa.string()),
    ("source_version", pa.string()),
    ("effective_at", pa.timestamp("us", tz="UTC")),
    ("observed_at", pa.timestamp("us", tz="UTC")),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
    ("record_sha256", pa.string()),
]
RECORD_SCHEMA = pa.schema(LINEAGE + [
    ("category", pa.string()), ("employee_id", pa.string()), ("visibility", pa.string()),
    ("data_json", pa.string()),
])
CHUNK_SCHEMA = pa.schema(LINEAGE + [
    ("chunk_id", pa.string()), ("employee_id", pa.string()), ("visibility", pa.string()),
    ("type", pa.string()), ("text", pa.string()), ("document_sha256", pa.string()),
])
RECONCILIATION_SCHEMA = pa.schema(LINEAGE + [
    ("employee_id", pa.string()), ("skill", pa.string()), ("status", pa.string()),
    ("role_source_id", pa.string()), ("role_version", pa.string()),
    ("matrix_source_id", pa.string()), ("matrix_version", pa.string()),
])


def build_tables(directory: Path, manifest: BronzeManifest, rows: list[IntakeRow]) -> dict[str, int]:
    employees, records, documents, reconciliations = [], [], [], []
    for row, original in zip(rows, manifest.payload["records"], strict=True):
        if row.issues:
            continue
        record = row.data
        source = record if row.category == "catalogue" else record.source
        lineage = {
            "dataset_version": manifest.dataset_version,
            "source_id": source.source_id,
            "source_version": source.version,
            "observed_at": source.observed_at,
            "effective_at": source.effective_at,
            "ingested_at": manifest.ingested_at,
            "record_sha256": original["record_sha256"],
        }
        visibility = "employee" if row.employee_id else "shared"
        if row.category == "employees":
            employees.append(SilverEmployee(
                employee_id=record.employee_id, role_id=record.role_id, role_version=record.role_version,
                scenario=record.scenario, dataset_version=manifest.dataset_version,
                source_id=source.source_id, source_version=source.version,
                effective_at=source.effective_at, observed_at=source.observed_at,
            ))
        values = record.model_dump(mode="json", exclude={"source", "path"})
        if row.category == "feedback":
            values["positive_count"] = len(values.pop("positives"))
            values["improvement_count"] = len(values.pop("improvement_areas"))
        records.append({
            **lineage, "category": row.category, "employee_id": row.employee_id, "visibility": visibility,
            "data_json": json.dumps(mask_values(values), ensure_ascii=False, sort_keys=True),
        })
        if row.text:
            documents.extend({
                **lineage, "chunk_id": f"{source.source_id}:{source.version}:{i}",
                "employee_id": row.employee_id, "visibility": visibility,
                "type": record.kind, "text": text, "document_sha256": original["document_sha256"],
            } for i, text in enumerate(chunks(row.text), start=1))
        reconciliations.extend(
            {**lineage, "employee_id": row.employee_id,
             **{**item, "skill": mask_text(item["skill"]) if item["skill"] else None}}
            for item in row.reconciliation
        )

    write_silver_employees(directory / "employees.parquet", employees)
    for name, schema, data in (
        ("records", RECORD_SCHEMA, records),
        ("document_chunks", CHUNK_SCHEMA, documents),
        ("document_reconciliation", RECONCILIATION_SCHEMA, reconciliations),
    ):
        pq.write_table(pa.Table.from_pylist(data, schema=schema), directory / f"{name}.parquet")

    with duckdb.connect(str(directory / "olap.duckdb")) as connection:
        for name in ("employees", "records", "document_chunks", "document_reconciliation"):
            connection.execute(f"CREATE TABLE {name} AS SELECT * FROM read_parquet(?)",
                               [str(directory / f"{name}.parquet")])
    return {
        "accepted_employees": len(employees), "accepted_records": len(records),
        "document_chunks": len(documents), "reconciliations": len(reconciliations),
    }
