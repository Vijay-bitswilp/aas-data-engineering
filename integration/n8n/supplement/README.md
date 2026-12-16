# Supplementary batch examples

Dataset `d002` extends the original `d001` release. Follow the [optional Compose loading steps](../../../SETUP.md#optional-supplementary-employees) and authorize the new employee IDs in the n8n credential. The existing base URL and routes apply.

| Employee | Scenario and supplied evidence | Context response | Semantic retrieval |
| --- | --- | --- | --- |
| EMP005 | API onboarding with prior API maintenance, a pre-transition assessment and first-week container verification | [JSON](context_EMP005.json) | [Request](retrieve_EMP005_request.json) · [Response](retrieve_EMP005_response.json) |
| EMP006 | Senior data engineering promotion with managerial and peer feedback, mentoring experience and a dimensional design review | [JSON](context_EMP006.json) | [Request](retrieve_EMP006_request.json) · [Response](retrieve_EMP006_response.json) |
| EMP007 | Observability PoC with strong Kubernetes and Docker skills, an unfamiliar collector, and a January 15 demo checkpoint | [JSON](context_EMP007.json) | [Request](retrieve_EMP007_request.json) · [Response](retrieve_EMP007_response.json) |

For each context example, send a GET request to `/employees/{employee_id}/context` with query parameter `as_of=2027-01-11T09:00:00+05:30` and optionally `dataset_version=d002`. For retrieval, send the corresponding request body to `POST /retrieve` with `d002` active. Select your scoped Header Auth credential for both. The supplied responses were captured from the Docker service.

The batch includes pre-transition training and assessment results as résumé and evidence text. The existing feature calculations use declared skills, role requirements, eligible feedback and capacity signals.
