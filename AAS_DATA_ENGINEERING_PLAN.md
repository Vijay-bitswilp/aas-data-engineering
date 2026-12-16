# AAS Data Engineering implementation plan

This plan maps the original BITS Pilani *Architecting AI Systems – Assignment I* to the Data Engineering scope and uses the team handoff's **Proposed Contract v1** for the integration boundary. Phase 1–4 Data Engineering acceptance is recorded below. The full rubric checks remain pending until their cross-phase evidence is complete. API questions in §6 require agreement with Application Engineering before the affected contracts are implemented.

The original BITS assignment and AAS handoff are course/team reference files. The repository includes the implementation and traceability documents.

## 1. Requirement traceability checklist

| Check | Rubric reference | Planned evidence | Phase |
| --- | --- | --- | --- |
| [ ] Describe all three journeys, the employee, manager, L&D partner and SME personas, the human approval boundary, operational constraints, source inventory and batch/on-demand/event-driven modes | Task 1 · Problem Formulation & CONOPS · 15% shared | Scenario walkthroughs, responsibility diagram and metric definitions. Data-side metrics include event-to-context latency, lineage coverage and readiness invariance across shifts and approved leave. Coordinate plan relevance, rubric clarity and post-training skill lift with Application Engineering. | 1, verified in 4 |
| [x] Ingest employee and role evidence, learning and rubric catalogues, schedule/workload signals, and ad hoc documents. Reconcile informal expectations and PoC evidence with the formal role or assignment. | Task 2 · Data Pipeline & Quality Gates · 30% shared with Task 3 | Source matrix and fixtures, Bronze manifests, reconciliation records with provenance, and extraction/retry tests | 1–2 |
| [x] Demonstrate the layered storage and query paths | Task 2 · same 30% component | Bronze JSON manifest, Silver schema, DuckDB query, SQLite operational and feature-registry records, and Qdrant filtered-query evidence. Document the Application-owned active plan and timeline storage boundary. | 1–3 |
| [x] Profile data and gate malformed records, stale JDs or rubrics, sharply conflicting feedback, missing schedule feeds, and sensitive data | Task 3 · same 30% component | Quality report, pass/quarantine and recovery evidence, redacted issue logs, restricted files and privacy control mapping | 2 |
| [x] Verify scoped authorization on the service boundary | Task 3 · same 30% component | Authenticated role- and employee-scope API tests | 4 |
| [x] Produce versioned shared fitment, feedback, gap and capacity features across the three tracks, with workload and prerequisite evidence | Task 4 · Feature Store & Skew/Leakage Prevention · 20% | Feature metadata and formulas, SQLite registry and snapshot evidence, and three contract-shaped outputs linked to their inputs | 3 |
| [x] Verify point-in-time feature retrieval, batch/on-demand parity, capacity-independent readiness and fairness across shift and leave patterns | Task 4 · same 20% component | Tested exclusions for future promotion/PoC outcomes and post-training scores, parity with SQLite, and controlled shift/leave pairs | 3 |
| [x] Verify live API response parity and authenticated feature and retrieval scope | Tasks 3–4 | Integration tests against API endpoints | 4 |
| [x] Supply contexts, catalogue, capacity, source evidence and quality gates to Application Engineering | Task 5 · Plan, Evaluation & Schedule Engine · 20% Application Engineering | Verified HTTP outputs and availability change examples for all three scenarios | 4 |
| [ ] Demonstrate generated learning plans, evaluation rubrics and rescheduling | Task 5 · Application Engineering | n8n workflows, before/after plans, reviewer evidence and timeline diffs | Joint demo |
| [x] Demonstrate Data Engineering versioning, failure recovery, observability and reproducibility | Task 6 · Versioning, Orchestration & Demo · 15% shared | Compose run and restart, release rollback, dataset/feature/index/event lineage, redacted audit, drift signals and HTTP sample outputs | 4 |
| [ ] Complete end-to-end application orchestration and the joint submission | Tasks 1, 5–6 | Application runs and outputs, combined architecture/pipeline PDF and at-most-five-minute demo | Joint submission |

The original requires prototype assets organised by stage, an architecture and pipeline **PDF** with design, diagrams, trade-offs, governance and sample outputs, and a joint live or recorded demo of up to five minutes. Submit a bundle up to 8 MB or a document linking to a Drive folder accessible to the evaluators. Keep generated databases and model weights out of the source archive. Confirm the due date against the assignment announcement.

## 2. Proposed architecture

```mermaid
flowchart LR
    Inputs["Synthetic records and documents"] --> Intake["Intake and source manifests"]
    Intake --> Bronze["Restricted Bronze JSON"]
    Bronze --> Gate["Validation, extraction and sanitization"]
    Gate --> Quarantine["Restricted quarantine"]
    Gate --> Silver["Accepted Silver Parquet"]
    Silver --> DuckDB["DuckDB analytical views"]
    DuckDB --> Features["Deterministic point-in-time transforms"]
    Features --> SQLite["SQLite operations, registry and snapshots"]
    Silver --> Embed["Local Sentence Transformers"]
    Embed --> Qdrant["Qdrant document chunks"]
    API["FastAPI /api/v1"] --> Intake
    API <--> SQLite
    API --> Embed
    API --> Qdrant
    n8n["n8n application boundary"] --> API
```

| Component | Proposed responsibility |
| --- | --- |
| Bronze JSON | Preserve received synthetic records or document envelopes with stable source ID, source version, content hash and receipt metadata. Keep Bronze outside the serving path and restrict access. |
| Validation and quarantine | Profile completeness, version freshness, conflicts, and volume of rejected records. Validate structure and cross-record references before publication. Route quarantined records to restricted handling and report reason codes. Preserve approved source evidence and escalate unresolved role, feedback, or capacity issues for correction. Keep raw payloads and raw free text out of audit logs, public errors, and retrieval indexes. |
| Silver Parquet and DuckDB | Publish typed, sanitized, versioned employee facts, role requirements, catalogue, schedule inputs and document chunks. Use DuckDB for as-of joins and analytical checks. Capture source, effective and observed timestamps so later corrections can be excluded from earlier historical views. |
| SQLite unified feature store | Record feature definitions and versions, provenance, immutable employee snapshots, availability events, idempotency keys and redacted audit events. Generate snapshots with the same feature logic for batch and API use. Treat DuckDB/Silver as the analytical source and SQLite as the operational read model. |
| Embeddings and Qdrant | Embed only approved text with a pinned small local CPU model. Store source/version, chunk identity, type, visibility, employee scope where applicable, and temporal metadata. Apply scope and as-of constraints within retrieval before ranking. Use deterministic chunk IDs and record the index/build version. |
| FastAPI | Serve the agreed JSON under `/api/v1`. Authenticate callers and enforce employee scope and write permissions server-side. Track request correlation, stage, status, latency, version and machine-readable error codes without dumping payloads. |

For the prototype, use one pipeline writer, SQLite transactions for operational writes, and staged batch outputs identified by dataset and index build. Publish a serving version only after the corresponding artifacts are complete. Track the active version in SQLite so a retry or failed build cannot expose a partially updated context and index. Effective time represents when a fact applies. Observed time represents when the system knew the fact. Use both for historical tests, subject to agreement on what `as_of` means externally.

Represent source lineage across input facts, snapshots and retrieved chunks. Keep synthetic protected attributes, if needed for tests, in a restricted evaluation fixture. Exclude protected attributes and raw private notes from feature computation and serving. Use controlled pairs with the same job-relevant inputs to test that protected attribute changes do not change scores or gaps, and that rotational shift or approved leave changes capacity while leaving readiness features invariant. Use feedback grounded in an explicit evidence scale and document residual proxy risk. Synthetic tests demonstrate the safeguard, with real-world fairness remaining unevaluated.

For the assignment's DPDP governance deliverable, document data purpose and minimization, retention and disposal for Bronze/quarantine and curated data, audit access, and role-scoped visibility for interview notes, promotion inputs and calendars. Give the application only authorized sanitized evidence and capacity.

The handoff assigns recommendations, rubric creation, prerequisite scheduling, rescheduling, plan persistence and review to the application. Data Engineering validates the integrity of catalogue references and returns durations, prerequisites and learning capacity for the application to consume. [API contract](docs/api_contract.md)

## 3. Proposed directory structure

```text
bits_aas/data_ingestion/
  README.md
  pyproject.toml
  requirements.lock
  compose.yaml
  Dockerfile
  docs/
    architecture.md
    feature_definitions.md
    api_contract.md
    traceability.md
  data/
    synthetic/          # Versioned employee, role, feedback, catalogue and schedule fixtures
    documents/          # Synthetic evidence documents with manifest metadata
    runtime/            # Ignored local Bronze, Silver, quarantine, DuckDB and SQLite artifacts
  mock/
    context_onboarding.json
    context_promotion.json
    context_stack_shift.json
  src/aas_data/
    schemas/            # Input, storage and public JSON models
    storage/            # JSON, Parquet, DuckDB and SQLite access
    ingestion/          # Validation, document processing, privacy and quarantine
    features/           # Derivations, snapshot publication and registry
    retrieval/          # Embeddings, indexing and filtered search
    api/                # FastAPI routes, identity and API error mapping
    observability.py
  tests/
    unit/
    integration/
    contract/
```

The tree shows the intended end state. The [README](README.md) describes the implemented Phase 1–4 paths. The deployed local Qdrant index persists in the Compose runtime volume.

## 4. Required dependencies

| Phase | Dependencies | Purpose |
| --- | --- | --- |
| 1 | Python 3.11–3.13 supported by project metadata, Python 3.12.3 verified, `pandas`, `pydantic`, `pyarrow`, `duckdb`, `pytest` | Fixture preparation, schemas, typed Parquet, local analytics and tests. Use standard-library `json`, `sqlite3`, `zoneinfo`, `hashlib` and `logging`. |
| 2 | Existing Phase 1 dependencies and the Python standard library | UTF-8 Markdown document extraction, source hashing, local file locking and structured audit. |
| 3 | `qdrant-client` with persistent local Qdrant, `sentence-transformers`, `transformers` and CPU PyTorch | Actual local embeddings and filtered retrieval using MiniLM pinned to the revision documented in the README. |
| 4 | `fastapi`, `uvicorn`, `httpx` for integration tests, Docker and Docker Compose | Versioned HTTP service, API tests and reproducible local deployment. |

Pin resolved Python packages, Compose image versions and the model revision when introduced. Include a documented initial model acquisition step and verify that the deployed pipeline can subsequently embed locally from the cached model. Use standard-library JSON-formatted logging and environment-supplied local configuration.

## 5. Phase responsibilities and acceptance criteria

### Phase 1 · Foundation, synthetic data, schemas and storage architecture

- Set up the Python package and test entry points. Define typed source and storage schemas, stable IDs, source metadata, storage paths and initial architecture documentation.
- Create linked fixtures for a new hire with resume, interview positives/gaps, formal JD and Week-1 notes, a promotion candidate with current/target JDs, competency matrix, appraisal, delivery history and 360 feedback, and a stack-shift employee with current stack, target platform, assignment or PoC brief and tight delivery window. Include rubric templates as catalogue input, modules with prerequisites, schedule/workload signals and representative ad hoc documents such as a KT note or meeting transcript. Add malformed `EMP004` missing `role_version`.
- [x] Establish the modular Python package, dependency configuration, runtime settings, environment template, and ignore rules.
- [x] Verify the three valid synthetic scenarios against input schemas and fixture reference checks. Verify the source ID/version metadata and five Markdown evidence files.
- [x] Verify the malformed record fails only the required `role_version` check.
- [x] Publish and validate contract-shaped context mocks for all three scenarios and the handoff quarantine sample. Record the two populated scenario field conventions for team review.
- [x] Verify the foundation smoke command writes and reopens Bronze JSON, Silver Parquet, DuckDB and SQLite. Confirm one analytical row per scenario, three SQLite employees, three registry definitions, and repeatable fixture output.
- [x] Document setup, architecture and rubric traceability. Record the Phase 1 test evidence in the [traceability checklist](docs/traceability.md).

### Phase 2 · Ingestion, document processing, quality, privacy and quarantine

- [x] Capture original structured records and Markdown bytes in permission-restricted Bronze with ingestion time, source versions and SHA-256 provenance.
- [x] Validate typed records and cross-source relationships. Verify stale and invalid JD/rubric versions, conflicting feedback, missing and invalid schedules, malformed documents, duplicate sources and invalid or circular prerequisites.
- [x] Extract, mask and chunk text. Record formal JD and competency-matrix links for Week-1 and PoC evidence. Quarantine explicit contradictions with source references for manual resolution.
- [x] Publish the three valid employee scenarios to Silver and DuckDB. Quarantine EMP004 with `MISSING_JD_VERSION` and exclude it from the accepted batch.
- [x] Preserve the quarantine history and verify correction using a new source and dataset version. Demonstrate idempotent replay and recovery after bounded publication retries.
- [x] Verify synthetic privacy canaries are excluded from curated records, retrieval input chunks, CLI results and structured audit. Document intended role visibility, retention and the limits of local masking and permissions.
- [x] Run all Phase 1 and Phase 2 tests. Record verified results in the [traceability checklist](docs/traceability.md).

### Phase 3 · Features, registry, vector indexing and safeguards

- [x] Compute shared deterministic fitment, skill gaps, sanitized feedback strengths and severity, Week-1 deltas, promotion scope gaps, stack deltas, urgency, capacity and catalogue prerequisites. Document formulas in [feature definitions](docs/feature_definitions.md).
- [x] Read the accepted DuckDB batch and store versioned definitions, source categories, dataset digests, immutable employee snapshots and provenance in SQLite.
- [x] Verify batch, on-demand and stored context parity. Test outcome and score exclusion, late or future-effective evidence, and shift/leave fairness with synthetic controlled pairs.
- [x] Generate CPU MiniLM embeddings and persist five approved chunks in Qdrant. Test semantic ranking, employee scope, temporal filtering, version selection, quarantined content and a PII canary.
- [x] Generate and validate actual handoff-shaped [context and retrieval samples](samples/phase3/README.md) for all three valid employees. Record the remaining public API decisions.
- [x] Run the full test suite, including actual embedding and retrieval integration tests. Record evidence in [rubric traceability](docs/traceability.md).

### Phase 4 · API, versioning, observability, deployment and end-to-end verification

- [x] Serve the six handoff routes, publish OpenAPI, and enforce bearer role and employee scopes with machine-readable errors and preserved quarantine responses.
- [x] Handle availability changes for all three employee scenarios with snapshot persistence, same-body replay, conflict detection, historical retrieval and unchanged competency scores.
- [x] Publish the active dataset only after validated Silver, snapshots and vectors are complete. Verify rollback, failed-build recovery and version lineage.
- [x] Persist redacted stage, request and workflow audit events. Provide a CLI for JD, competency, rubric, quality and disruption review signals.
- [x] Build and start Docker Compose, download the pinned model into its volume, verify service-name HTTP access from a peer container, and re-run the HTTP demonstration after restart.
- [x] Run all automated tests. Capture real [HTTP responses and requests](integration/n8n/README.md) and update [rubric traceability](docs/traceability.md).
- [ ] Exercise the actual Application Engineering workflows and record joint submission evidence once available.

## 6. API decisions and joint submission

The [API contract](docs/api_contract.md) records the implemented cutoff, scenario types, quarantine, versioning, availability, authorization and audit conventions, plus the details to confirm when n8n is connected. The [integration package](integration/n8n/README.md) includes requests, responses, a captured OpenAPI schema and a repeatable HTTP client. Plan generation, evaluation rubric generation, plan persistence, prerequisite-aware schedule changes and reviewer workflows remain Application Engineering deliverables.

The combined report and demo still need the agreed personas and human review flow, plan relevance and rubric clarity measures, post-training skill lift, live schedule changes for all three cases and timeline diffs. The original asks for a PDF and a live or recorded walkthrough of at most five minutes, in a bundle up to 8 MB or an accessible Drive submission.
