# Data Engineering architecture

```mermaid
flowchart LR
    Synthetic["Structured synthetic bundle and malformed case"]
    Documents["Markdown evidence and versioned references"]
    Synthetic --> Smoke["Foundation smoke command"]
    Documents --> Synthetic
    Smoke --> Bronze["Bronze JSON envelope"]
    Smoke --> Silver["Silver employee index in Parquet"]
    Silver --> DuckDB["DuckDB employee analytics"]
    Smoke --> SQLite["SQLite operations and feature registry"]
    Source["Handoff context shape and synthetic source values"] --> Mocks["Static JSON mocks for n8n"]
```

In Phase 1, the smoke command validates the known-well-formed bundle as one unit. It copies the raw malformed example into Bronze separately and projects only the valid bundle's employees into Silver. The Phase 2 ingestion command adds per-record validation, profiling, privacy scrubbing, quarantine, extraction and reconciliation.

## Source records

`data/synthetic/d001.json` contains three employee profiles and resumes, five JDs and matching competency matrices, four feedback entries, six training modules and six versioned rubric templates, three baseline availability records, four workload signals, and references to five Markdown documents. `employee_malformed.json` holds the fourth record. Role, module, template and employee references are checked by fixture tests. Feature snapshots and session or personnel data use stable synthetic IDs.

Source metadata records when a fact becomes effective and when it was observed, using offset-aware timestamps. A future workload signal can be known before its effective date. Use both timestamps to support future point-in-time features. Bronze preserves source representations. The Silver index stores UTC timestamps with source ID and version. Document references include sharing scope and a relative path.
  
## Storage responsibilities

| Store | Phase 1 foundation and trade-off |
| --- | --- |
| Bronze | Canonical UTF-8 JSON lets a reviewer inspect the original structured fixture records and verify the payload hash. Replaying identical content for a version keeps the existing file. Conflicting content for that version raises an error. |
| Silver | Pandas and PyArrow write typed Parquet for the stable employee index. The index excludes resume highlights, private notes and calendar details. Document contents remain outside the Silver index. |
| OLAP | DuckDB materializes an employee table from Parquet and supports local SQL without a separate server. The smoke command rebuilds that table from the same fixture input. |
| OLTP and registry | SQLite starts with dataset lineage, employee lookup and three initial definitions. Phase 3 adds the complete versioned registry, historical snapshots and provenance. Foreign keys constrain snapshots to known employee and dataset pairs. |
| Document retrieval | Phase 1 provides the source files and metadata. Phase 3 indexes sanitized chunks in persistent local Qdrant with temporal metadata and employee scope. |
| Integration boundary | The hand-authored JSON mocks let the application consume the handoff shape independently. Application Engineering owns plan generation, scheduling, rubric generation, review and active plan persistence. |

## Phase 2 ingestion path

```mermaid
flowchart LR
    Sources["Structured feeds and Markdown evidence"] --> Capture["Capture and hash source payload"]
    Capture --> Bronze2["Private Bronze receipt"]
    Bronze2 --> Gates["Validate references, extract and scrub, reconcile"]
    Gates --> Quarantine["Restricted quarantine and correction history"]
    Gates --> Stage["Stage accepted Parquet and DuckDB"]
    Stage --> Commit["Publish versioned batch"]
    Bronze2 --> Audit["Structured audit log"]
    Gates --> Audit
    Stage --> Audit
```

A versioned batch is available to readers only after the Silver tables and the DuckDB database are staged together and published. Bronze and quarantine remain independently inspectable by the operator after a publication failure. Access scope stays attached to each document and record. See [ingestion, quality and governance](ingestion.md) for the schema, replay rules and visibility policy.

[Assignment traceability](traceability.md) · [API contract](api_contract.md)


## Phase 3 feature and retrieval path

DuckDB supplies immutable accepted batch data. One scoring path supports batch materialization to SQLite and on-demand calculation at an explicit historical cutoff. SQLite also supports reads of prior materialized snapshots. Sanitized document chunks join approved source records before CPU MiniLM embedding and persistent Qdrant storage. Retrieval applies employee and time filters in Qdrant. [Feature rules and safeguards](feature_definitions.md)


## Phase 4 service and release publication

```mermaid
flowchart LR
    N["n8n HTTP requests"] --> A["FastAPI /api/v1 and scoped bearer keys"]
    A --> I["Phase 2 intake and quality gates"]
    I --> P["Immutable accepted Silver and DuckDB"]
    P --> S["SQLite feature snapshots"]
    P --> V["Local Qdrant index"]
    S --> R["Transactional active release"]
    V --> R
    A --> E["Append-only availability events"]
    E --> S
    A --> L["Redacted persistent stage audit"]
```

An accepted intake prepares Silver, the feature snapshots and the vector index before advancing the single active release pointer. The activation and request receipt commit together in SQLite. Rejected or interrupted candidates can leave diagnostic artifacts but are never served. Event rows and their recalculated snapshots commit together. Request and event replays return the original response. Service restart reopens the active release and the persisted artifacts.

## Recovery and monitoring

Use an explicit retained `dataset_version` and `as_of` on context reads to reconstruct an old response with current scoring code for that release. The stored snapshot and registry preserve the original rule version, canonical responses and source lineage. For retrieval reproduction against an older release, run the CLI with the dataset and cutoff or temporarily activate it. Archive source and model versions when changing the calculation code.

To roll back the service pointer, stop writes, then run `python -m aas_data.service activate <dataset_version>` in the configured runtime. With Compose, use `docker compose exec data-api python -m aas_data.service activate d001`. The command requires a retained complete release and keeps availability and audit history. Failed ingest requests can be retried with the same request ID and body. Preserve the volumes when restarting or rebuilding the service.

Run `python -m aas_data.service monitor` or `docker compose exec data-api python -m aas_data.service monitor` for redacted operational signals. It compares retained release sources for changed JDs, competency matrices and rubrics, reports recent quarantine counts, and counts employee scopes with at least two availability changes in 28 logical days. Review affected rules and learning evidence when versions change, investigate sustained quarantine increases, and review recurring capacity disruption with the L&D owner. These signals prompt human review.

API audit events are written to `api/audit.jsonl` and Phase 2 stage events to `ingestion/audit.jsonl`, joined by correlation ID. The shared workflow audit table stores restricted fingerprints for opaque fields and records allowed stages and statuses. Correlation, latency, release versions and outcome codes are available without credentials, request bodies, query strings or private feedback in logs. Rotate restricted audit files and dispose of runtime volumes under the steward's retention procedure. See [quality and governance](ingestion.md).
