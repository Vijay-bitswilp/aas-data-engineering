# Phase 3 feature definitions and verification

The shared scoring rules are versioned as `rules001`. They read the published, sanitized DuckDB tables for a specified dataset version. Results are persisted in the existing SQLite operations database with feature and source metadata. The public context remains the handoff's `schema_version: "1.0"` object.

## Feature definitions

| Feature | Source and rule |
| --- | --- |
| Current and required skill levels | Use the validated employee skill map and the competency matrix for the exact target role and JD version. Levels range from 0 to 3. |
| Skill gaps | For each positive requirement, compute `max(required - current, 0)`. Treat an unlisted current skill as 0. Return positive gaps in skill-name order. |
| Fitment | Average `min(current / required, 1)` over positive requirements, then round to four decimal places. A target with no positive requirements returns 0. |
| Feedback strengths and severity | Sum sanitized positive counts by eligible source channel for the internal strength metadata. Severity is 0 if there are no improvement items and otherwise `min(3, 1 + largest improvement count from an eligible source)`. This count-based score describes feedback signals and has limited ability to reflect their practical importance. |
| Week-1 responsibility gaps | Read eligible Week-1 reconciliation links for the exact JD and matrix. Include aligned skills with positive gaps and supplemental expectations. Use a recognized phrase from the sanitized text when available, such as `container deployment`, otherwise use the skill label. |
| Promotion readiness gaps | For promotion, return positive gaps for target skills outside the current role's positive competency requirements. General skill gaps still show depth increases for existing skills, such as SQL. |
| Stack delta and urgency | For stack shifts, list target skills with a positive gap. A deadline within 21 local calendar days, including overdue dates, yields `high`; other cases yield `normal`. Actual case scheduling belongs to the application. |
| Weekly learning capacity | Use the accepted baseline hours, timezone, start date and deadline. For the current or next applicable Monday-start week through the next 11 weeks, a known workload signal can cap capacity for overlapping weeks. The minimum of overlapping caps wins, including zero on leave. Public `weekly_learning_hours` reports the baseline. `capacity.overrides` reports reductions, and detailed high-workload windows remain internal. |
| Training catalogue and dependencies | Select modules that teach a skill with a positive gap, include their eligible transitive prerequisites and sort them in stable topological order. A module with an unavailable rubric or prerequisite is excluded. The output carries prerequisite IDs, durations and reviewer roles for the application. |

The onboarding calculation is `(1 + 1/3 + 0) / 3 = 0.4444`. Promotion uses `(1 + 2/3 + 1/3 + 1/2) / 4 = 0.625`. The stack shift uses `(1 + 0 + 1/3) / 3 = 0.4444`.

## Time, versions and parity

- The input allowlist covers employee skills, JDs, matrices, sanitized feedback counts, catalogue data, availability, workload signals and scoped document evidence. Promotion decisions, PoC outcomes and post-training scores are structurally excluded, even at later cutoffs.
- Ordinary facts must have both `effective_at <= as_of` and `observed_at <= as_of`. Eligibility is evaluated before selecting the latest source revision. Reconciliation links and retrieval documents use both limits. Known future workload windows are intentionally available once observed and affect capacity only. The wall-clock ingestion timestamp is lineage, while `observed_at` is the input's historical knowledge time. Missing required historical evidence causes the calculation to report that it is unavailable.
- Batch and on-demand computation use the same function over DuckDB. SQLite stores the 13 versioned definitions and their source categories, the registered dataset digest, immutable employee contexts keyed by feature version, and internal metadata for strengths, workload, prerequisite order and provenance. Provenance includes source IDs and versions, effective/observed timestamps and accepted record hashes.
- The snapshot ID hashes the canonical result, dataset version, cutoff, rule version and metadata. Equivalent offset representations of a cutoff yield the same snapshot. SQLite historical reads select the last materialized snapshot at or before the cutoff for a specific dataset and rules version. On-demand calculation evaluates the exact requested instant.

## Fairness verification

Readiness uses job-relevant skills and eligible feedback counts. Employee shift, leave, workload, team and protected or unrelated fields do not directly enter scoring. In a controlled test, changing the rotational shift and removing observed shift and leave constraints changed weekly overrides from `2.5` and `0` to the baseline, while skills, fitment, gaps and feedback signals stayed equal. Synthetic controlled pairs verify this rule for the test cases. They do not estimate group disparities, remove potential proxy bias in competency evidence, or calibrate feedback across employee populations.

## Local vector and retrieval path

The persistent Qdrant local engine indexes approved Silver chunks using cosine similarity over 384-dimensional embeddings. Sentence Transformers loads the pinned MiniLM revision on CPU from the local cache. Point IDs are deterministic, and a build version includes the approved corpus and model revision. Payloads carry document/source identity, document hash, visibility and employee scope, effective/observed timestamps, dataset and index versions, and the chunk ID. [Pinned all-MiniLM-L6-v2 model](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/tree/c9745ed1d9f207416be6d2e6f8de32d1f16199bf) · [Qdrant local storage](https://github.com/qdrant/qdrant-client#local-mode)

Indexing cross-checks the approved document record, accepted employee scope and privacy patterns before writing. Querying enforces an accepted employee, shared or matching employee visibility, and both temporal limits in the vector filter. Older revisions are eligible only while they are the latest eligible version of that source. The handoff response returns `{documents: [{source_id, text, version, type}]}`. The Phase 4 API authenticates the caller and verifies employee scope before semantic retrieval. This local setup is for the approved synthetic corpus.

See [actual context and retrieval samples](../samples/phase3/README.md) and [verified results](traceability.md#phase-3-verification).


## Availability events in Phase 4

The calculation uses eligible committed events in both offline and on-demand modes. Each event supplies absolute weekly hours, with the latest eligible event replacing earlier event or source caps for its listed week. Events equal to the baseline remove that week's exception. Cutoffs before an event reproduce the previous capacity. Event provenance appears in snapshot metadata alongside the calculation version. Only the capacity branch reads event overrides, so competency evidence and readiness remain independent of the event. [API contract](api_contract.md)
