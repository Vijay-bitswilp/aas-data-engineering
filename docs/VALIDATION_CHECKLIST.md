# System Validation and Test Record

## Objective

Verify the AAS learning and development pipeline from employee intake to plan generation and schedule recalculation. Use the existing synthetic employee records and exported workflows.

## Validation scope

| Test ID | Area | Input or action | Expected result |
| --- | --- | --- | --- |
| T01 | Valid intake | EMP001, EMP002 or EMP003 using valid source records | Accepted employee context is available. |
| T02 | Invalid intake | Original EMP004 fixture with missing role_version | Quarantine; no accepted feature snapshot or learning plan for the invalid record. |
| T03 | Feature calculation | EMP001 current and required skills | Fitment 0.4444; FastAPI and Docker gaps of 2. |
| T04 | Promotion features | EMP002 | Fitment 0.625; promotion and skill gaps available. |
| T05 | Stack-shift features | EMP003 | Fitment 0.4444; Kubernetes and OpenTelemetry gaps of 2. |
| T06 | Evidence retrieval | EMP003 observability-related query | Relevant approved evidence returned within employee and time scope. |
| T07 | Prerequisites | Inspect a generated onboarding schedule | M01 assessment precedes M02 learning. |
| T08 | Capacity | EMP001 availability reduction to 1.5 hours in the weeks of Jan 11 and Jan 18 | Weekly allocations respect capacity; remaining work shifts to later weeks. |
| T09 | Zero availability | EMP002 event reducing Jan 11 capacity to zero | No learning or assessment allocated that week. |
| T10 | Assignment deadline | EMP003 schedule with reduced capacity and Jan 22 deadline | Check final assessment week and confirm actual assessment slot before the deadline. |
| T11 | Versioning | Compare scheduled and revised plans | Version increments, previous plan remains available, timeline differences are recorded. |
| T12 | Review | Check the reviewer decision against the plan version | Only an authorised reviewer can approve the exact version; later versions require review. |

## Observations

Record the outcomes actually reviewed or executed. If the backend is unavailable, inspect the repository's captured API responses and archived workflow outputs and record the verification as an offline review. Do not mark an unexecuted live API test as passed.

| Test ID | Verification mode (live / archived output / source review) | Observed result | Status | Evidence path or execution ID |
| --- | --- | --- | --- | --- |
| T01 | | | | |
| T02 | | | | |
| T03 | | | | |
| T04 | | | | |
| T05 | | | | |
| T06 | | | | |
| T07 | | | | |
| T08 | | | | |
| T09 | | | | |
| T10 | | | | |
| T11 | | | | |
| T12 | | | | |

## Evidence locations

- `tests/`: automated backend tests.
- `integration/n8n/examples/`: archived HTTP inputs and responses.
- `n8n-workflows/`: exported workflow definitions.
- `docs/traceability.md`: backend requirement traceability.
- Group workflow execution records: application runtime evidence when available.

Record the reviewed commit SHA, date, observations, limitations and any corrections identified before committing the completed validation record.
