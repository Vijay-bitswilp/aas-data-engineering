# Phase 2 ingestion, quality and governance

## Run and inspect a batch

From `bits_aas/data_ingestion`, install the project as described in the [README](../README.md), then run the default demonstration.

```sh
aas-data ingest
aas-data ingest
```

The first invocation publishes the checked-in `d001` bundle with EMP004 sent as an extra employee input. The second returns `status: replayed`. Use a private `AAS_DATA_ROOT` for disposable experiments. The batch operates on one full set of related records at a time.

| Location under `AAS_DATA_ROOT` | Purpose |
| --- | --- |
| `bronze/batches/d001.json` | Exact JSON source files and acquired document bytes as base64, per-record canonical hashes and document byte hashes, stable source IDs/versions, quality cutoff and a UTC receipt timestamp |
| `quarantine/d001.json` | Restricted per-record issue codes, source references and hashes, and employee-level quarantine summaries |
| `silver/batches/d001/employees.parquet` | Phase 1 employee schema for the accepted employees |
| `silver/batches/d001/records.parquet` | Accepted source records with typed lineage, employee scope, and a sanitized JSON payload |
| `silver/batches/d001/document_chunks.parquet` | Sanitized passages with scope, stable chunk IDs and document hashes |
| `silver/batches/d001/document_reconciliation.parquet` | Accepted evidence links with skill, reconciliation status and role/matrix provenance |
| `silver/batches/d001/olap.duckdb` | Materialized `employees`, `records`, `document_chunks` and `document_reconciliation` tables |
| `ingestion/audit.jsonl` | Structured stage events with UTC time, dataset version, status, per-category counts and issue codes or retry attempt where applicable |
   
The ingestion directories are private to the current OS user. Bronze and quarantine files are written with owner-only permissions. The Phase 1 `smoke` command retains its own paths.

For a custom batch, supply a JSON bundle and document directory. Repeat `--employee` for extra single-employee JSON inputs. Referenced files must be local UTF-8 Markdown under the document directory, up to 128 KiB. The archive stores exact bytes for successfully acquired files, including documents with invalid text encoding. Missing, unreadable and oversized documents receive reason codes and keep their source manifest record.

```sh
aas-data ingest --bundle /path/to/corrected.json --documents data/documents \
  --dataset-version d002 --corrects d001
```

To repair EMP004, use a full bundle built from the original source set. Add the corrected employee with `role_version: jd001`, bump its source version, and include a valid availability record. Keep corrected evidence versioned and review the new quarantine results. `--corrects` links to the previous report. Repairs resolved by source identity are recorded in the new report. The earlier receipt and quarantine history remain available to the owner.

A dataset version identifies an exact source bundle, set of acquired bytes, cutoff and correction link. Reusing a committed version with changed content fails. A source identity and version also identify the original record and document bytes across batches. Use a new source version for changed content. By default the quality cutoff is the latest observation timestamp in the batch. `--as-of` accepts an offset-aware ISO timestamp and supports stale-version demonstrations. This local quality cutoff governs JD and rubric validation. Public historical context semantics remain subject to the API agreement.

## Gates, reconciliation and recovery

- Pydantic validates individual records with strict JSON types. The cross-record gates check required current/target JD and competency references where present, referenced rubric versions, training duration, catalogue version, prerequisite existence and cycles, duplicate identities, employee ownership, and schedule shape and bounds. The effective and observed timestamps determine which JD and rubric version is usable. An invalid current revision with valid lineage metadata blocks its dependent instead of falling back to the older revision.
- Direct feedback conflicts are matching normalized claims scored as both strengths and improvement areas. Explicit wording such as “can operate Docker” and “cannot operate Docker” is compared as the same claim. Indirect and nuanced disagreement requires human review.
- The document parser removes Markdown link destinations and markup, extracts readable text and creates bounded chunks. An explicit skill vocabulary and small alias list link Week-1, PoC and meeting evidence to formal JD descriptions and competency matrices. Additional requirements stay separate as supplemental evidence. Incompatible explicit statements go to quarantine with sanitized role and matrix provenance. Unmapped statements retain evidence for review without amending the role.
- Employee-level failures exclude the profile and dependent employee evidence from the accepted batch. Independently invalid shared records are quarantined. A rejected prerequisite also excludes its dependent modules. The reason codes and source refs support human correction and re-ingestion.
- A single local writer stages every Parquet and DuckDB file in one directory before atomically publishing by dataset version. Up to three attempts handle transient publication errors. Exhausted attempts retain the Bronze receipt and quarantine report, and a retry of the same input reuses the receipt timestamp. Exact replay of a completed batch returns the committed counts. The published batch directory is the local completion marker.

## Visibility, privacy and retention

| Role | Intended visibility |
| --- | --- |
| Data steward or assigned DE operator | Restricted raw Bronze and quarantine access for quality review and correction, via the dedicated runtime owner account |
| Employee | Own authorized sanitized context and evidence, once a scoped interface is available |
| Hiring, reporting or PoC manager | Sanitized context and evidence for the assigned employee. Interview notes, private promotion inputs and detailed calendars are restricted. |
| L&D partner or SME assessor | Approved catalogue and shared materials, and the scope-limited evidence needed for a designated review |
| Application service | Sanitized context and authorized retrieval evidence under its service and employee scope. Raw records, quarantine files and operational logs are restricted. |

Phase 2 enforces OS-level directory ownership and preserves employee/shared metadata in curated data. Identity and role checks at the service boundary are planned for the integration phase. DuckDB runs inside the restricted data runtime.

The synthetic-data policy removes private feedback prose from curated data and retains only its channel and counts. Calendar records contain dates and learning-hour signals. The text scrubber masks common email and phone formats, PAN-like values, grouped Aadhaar-like identifiers, and labeled contact or sensitive lines. The tests use synthetic canaries. Pattern masking has limited coverage for free-form names, unusual formats and contextual sensitive statements, so only approved synthetic sources should be loaded into this prototype.

For the assignment's DPDP governance design, document the processing purpose, minimize exposed fields, maintain provenance, and assign dataset review and disposal to the data steward. The proposed prototype retention is to keep restricted data only through evaluation and any necessary correction window, then remove the applicable Bronze, quarantine, curated/OLAP copies, audit entries and backups under the steward's process. For a correction or removal request, identify related records through source lineage and republish the updated curated batch. Retention is an operator procedure at this phase. [Assignment traceability](traceability.md)
