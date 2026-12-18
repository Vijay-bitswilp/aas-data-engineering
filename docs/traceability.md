# Assignment traceability

The original BITS assignment assigns 30% to Tasks 2–3 and 20% to Task 4. Tasks 1 and 6 contribute 15% each and are shared with Application Engineering. Task 5 contributes 20% and belongs to Application Engineering. The [implementation plan](../AAS_DATA_ENGINEERING_PLAN.md) maps the full assignment. The checks here record verified Phase 1–4 Data Engineering acceptance.

| Rubric area | Verified evidence | Remaining evidence |
| --- | --- | --- |
| Task 1 · CONOPS, 15% shared | [README](../README.md) identifies the three journeys, and [architecture](architecture.md) documents the storage flow and application boundary. | Joint stakeholder flows, human review, execution modes, metrics and demo evidence |
| Tasks 2–3 · Data Pipeline and Quality Gates, 30% | [x] Multi-source ingestion, restricted Bronze with lineage, quality gates, scrubbing, quarantine and correction, curated Silver and DuckDB, scoped Qdrant, and service-side identity and write authorization | Report assembly and governance review |
| Task 4 · Feature Store and Safeguards, 20% | [x] Versioned SQLite, point-in-time DuckDB inputs, deterministic metrics, batch/online/API parity, leakage and fairness tests, and event-driven capacity for all scenarios | Reuse of the outputs by the live application |
| Task 5 · Plan, Evaluation and Schedule Engine, 20% application | [x] Sanitized static handoff examples and generated context and retrieval responses for integration | Application-owned working plans, rubrics and rescheduling with before/after diffs |
| Task 6 · Versioning, Orchestration and Demo, 15% shared | [x] Source-to-release lineage, staged activation and rollback, shared audit, drift review signals, actual Compose deployment, persistence and HTTP demo | Application orchestration and combined final demo |

## Phase 1 verification
   
- Python 3.12.3. `python -m pytest -q` reported **16 passed**.
- `aas-data smoke` wrote dataset `d001` with Bronze SHA-256 `b4ee6bec5ac312685952c147fe77cfa32b822bee5323cbc26fa0eb20742423f3`. Bronze contains the three valid structured records and the separate malformed fixture.
- Parquet and DuckDB each contain EMP001, EMP002 and EMP003. DuckDB reports one row per scenario. SQLite contains three employee rows, three feature definitions and zero snapshots.
- The malformed fixture fails Pydantic with `role_version` missing. The mock quarantine JSON uses the handoff's issue code.
- The smoke test reopens the four stores, verifies the Bronze digest and UTC Parquet schema, repeats the write and confirms SQLite rejects a snapshot reference for EMP004.


## Phase 2 verification

- Python 3.12.3. `python -m pytest -q` reported **36 passed**, including all 16 Phase 1 checks.
- `aas-data ingest` published version `d001` with EMP001, EMP002 and EMP003, **45 accepted source records**, five sanitized document chunks and four evidence links. EMP004 was the sole quarantined record with `MISSING_JD_VERSION`.
- The integrated tests reopened Parquet and DuckDB, confirmed that rejected employee evidence was absent, and verified document bytes, content hashes, source versions, timestamps and reconciliation links.
- Synthetic PII and private feedback canaries appeared in restricted source artifacts only. The tests checked their absence from the Silver tables, document chunks, audit entries and ingest summary.
- The checks exercised stale and invalid versions, conflicting feedback, invalid and missing schedules, malformed documents, contradictory requirements, invalid references, cycles, duplicate sources, version conflicts, correction and bounded retry after staged failure. A repeated CLI run returned `replayed`.


## Phase 3 verification

- Python 3.12.3. `python -m pytest -q` reported **44 passed**, with the actual vector integration tests executed and all 36 earlier-phase tests passing.
- Dataset `d001` at `2027-01-04T09:00:00+05:30` produced three SQLite snapshots under `rules001` and registered 13 feature definitions with input metadata. EMP004 was excluded. Fitment was **0.4444**, **0.625**, and **0.4444** for EMP001, EMP002 and EMP003.
- At matched cutoffs, batch calculation, on-demand calculation and SQLite reads produced identical validated contexts and metadata. Later cutoffs introduced known capacity overrides. Tests excluded promotion and PoC outcomes and post-training scores, checked effective and observed-time gates, and verified readiness invariance when shift and approved leave changed learning capacity.
- CPU MiniLM wrote five 384-dimensional vectors to persisted Qdrant index `idx-73d5a7cf4453f03bcfb0ddd2`. The top source for each generated example was DOC001, DOC005 and DOC004 respectively. Tests enforced cross-employee scope, future and late document filtering, latest eligible revision, and exclusion of unapproved content and a PII canary.
- The six [generated JSON samples](../samples/phase3/README.md) round-trip through the handoff schemas and match regenerated results. [Feature rule details](feature_definitions.md)


## Phase 4 verification

- Python 3.12.3. The full automated suite reported **53 passed**, including all 44 earlier-phase tests. The HTTP integration suite exercised typed errors, bearer roles, scoped real-model retrieval, all three valid scenarios, rejection of EMP004, availability validation, concurrent and sequential replay, history and batch/API parity, failure recovery, rollback, observability and audit redaction.
- Docker Compose built the CPU image, cached the pinned model in a volume, and reached healthy status. A separate container on the Compose network reached `http://data-api:8000/api/v1/health`. The HTTP demo passed on the published loopback port, then passed using the same runtime and request IDs after a service restart. The monitoring command reported the active dataset, rule and index versions and aggregate quality signals.
- The [n8n handoff package](../integration/n8n/README.md) contains captured HTTP responses, OpenAPI, and the verification script. The HTTP client simulated n8n requests. Actual application workflow execution, learning plans, rubrics, rescheduling and timeline diffs remain to be supplied by Application Engineering.
- The combined architecture and pipeline PDF and joint five-minute submission are still shared deliverables. The Data Engineering evidence includes scenario fixtures, measured stage latencies in audit, provenance and quarantine checks, scope tests, and synthetic readiness-invariance checks.

## GitHub packaging and n8n Cloud verification

- Exported the Git-visible files into an empty directory and generated new local API credentials. The source scan found no matching credential signatures, local checkout paths, or files larger than 1 MB. The original course and team documents stay in the local workspace.
- Built the Compose service and started it with new model and runtime volumes. The initial release contained 45 curated records, three feature snapshots and five Qdrant points.
- Ran the HTTP verifier for all six endpoints, three valid scenarios, EMP004 quarantine, authorization, availability and audit. Recreated the service with `HF_HUB_OFFLINE=1`; the app reused the cache, and the verifier passed again with persisted event and request IDs.
- Built the Docker test target and ran all 53 tests with networking disabled and the verified model cache mounted read-only.
- Public ngrok and n8n Cloud checks remain pending. Run the public HTTPS health check and the first n8n HTTP Request nodes using [SETUP.md](../SETUP.md).

## Optional supplementary ingestion verification

- Started Docker Compose from the original `d001` baseline. Loaded 23 additional source records from the opt-in `d002` batch, yielding 68 accepted source records, six accepted employees, and EMP004 quarantined with `MISSING_JD_VERSION`.
- Verified that the cumulative release built six feature snapshots and a ten-point Qdrant index, including five new document chunks. All six employees had context and scoped retrieval over HTTP. The original baseline snapshots and evidence remained available.
- Replayed the loader, verified matching records and vector IDs, and restarted the API with the same runtime. The scoped credentials and quarantine response continued to work. Restoring the original release was exercised in the integration tests.
- The full Docker suite passed 56 tests, including the 53 prior tests. [Captured contexts and retrieval responses](../integration/n8n/supplement/README.md)
