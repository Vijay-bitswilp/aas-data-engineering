# End-to-End Workflow Guide

## Purpose

This guide describes how data moves between the Data Engineering and Application Engineering components of the AAS L&D system. It complements the repository README and setup instructions by explaining the execution order and dependencies between stages.

## Pipeline flow

1. Synthetic employee, role, learning catalogue, workload and document inputs enter the ingestion pipeline.
2. Source records are preserved in Bronze JSON. Validation and privacy gates separate accepted from quarantined inputs.
3. Accepted data is published to Silver Parquet and analytical DuckDB tables. Approved document chunks are embedded using MiniLM and indexed in Qdrant.
4. Point-in-time feature transformations calculate skill gaps, fitment, scenario-specific features and learning capacity. The versioned snapshots are stored in SQLite.
5. FastAPI exposes the context, retrieval, intake, availability and audit interfaces to the application.
6. n8n retrieves context and relevant document evidence, requests a draft learning plan and rubric from Gemini, validates the draft, schedules learning and assessments, and persists versioned plans and reviews.

## Integration boundary

The backend runs in Docker and is accessible from n8n Cloud through the configured ngrok HTTPS endpoint. n8n calls the backend APIs rather than connecting directly to DuckDB, SQLite or Qdrant. Configure API credentials in n8n; do not include tokens or Gemini credentials in workflow exports.

| Interface | Responsibility |
| --- | --- |
| GET /api/v1/health | Verify backend connectivity. |
| POST /api/v1/ingest | Validate submitted source records and return quality status. |
| GET /api/v1/employees/{id}/context | Fetch employee-specific features, catalogue, source versions and capacity. |
| POST /api/v1/retrieve | Retrieve approved and scoped semantic evidence. |
| POST /api/v1/availability/events | Register a schedule change and obtain updated context. |
| POST /api/v1/audit | Record redacted stage-level audit events. |

## Application workflow dependencies

| Stage | Input | Output / next step |
| --- | --- | --- |
| W00 - Connectivity check | API base URL | Confirm service is reachable before other workflows. |
| W01 - Intake and quality gates | Full record and request ID | Accepted context or quarantine; stop processing rejected input. |
| W02 - Context retrieval and AI draft | Employee ID and retrieval query | Catalogue-aligned plan, draft rubric and plan ID (v0). |
| W03 - Scheduling and versioning | Plan ID produced by W02 | Prerequisite-aware schedule and version 1 pending review. |
| W04 - Availability and rescheduling | Scheduled plan ID, employee ID, event ID, capacity overrides and completed module IDs | Updated plan version and timeline differences. |
| W05 - Human review | Exact plan ID/version, authorised reviewer and decision | Review record and aggregate approval status. |
| W06 - Drift check | Employee ID | Comparison of planned and current feature, dataset, role and catalogue versions. |

The exported prototype workflows use manual triggers. For already-published employees, begin at W02 after verifying connectivity. Run W03 with the plan ID from the same W02 execution. W04 must use the matching employee and scheduled plan ID. W05 requires the exact reviewed version; a later schedule version must be reviewed separately.

## Failure handling and state

- Quarantine is a domain result: inspect quality_status before continuing.
- Repeat identical availability events with the same event ID only for replay; do not reuse an event ID for a different payload.
- Do not overwrite historical plan rows. New schedules are saved as a new plan version.
- If context or retrieval is unavailable, stop the dependent application stage rather than inventing employee information.
- If module dependencies are invalid or the required effort cannot fit the configured schedule window, stop and request review.
- Weekly scheduling does not establish an exact appointment time; assessors must confirm deadline-day availability.

## Verification before handoff

Review the current workflow exports, API contract and setup documentation against this guide. Record the reviewed commit SHA and any integration or documentation discrepancy. Update this guide to reflect verified implementation details before committing it.
