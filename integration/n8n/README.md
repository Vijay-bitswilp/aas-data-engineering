# n8n Cloud HTTP handoff

Start the API and host ngrok agent using [SETUP.md](../../SETUP.md). Use the forwarded HTTPS address with `/api/v1` appended, for example `https://your-assigned-domain.ngrok-free.app/api/v1`. Keep both processes running while n8n Cloud makes requests.

## Configure the public base URL once

- **Across workflows with Variables.** If your workspace offers Custom Variables, create `AAS_API_BASE_URL` with the HTTPS base URL and no trailing slash. Use expressions such as `{{ $vars.AAS_API_BASE_URL + '/health' }}`. Update the variable when the assigned HTTPS address changes. [n8n Custom Variables](https://docs.n8n.io/code/variables/)
- **One value per workflow.** Add an **Edit Fields (Set)** node named `AAS Config` before the AAS requests. Set the string `aas_api_base_url` to the same HTTPS base URL. In each HTTP node use `{{ $('AAS Config').first().json.aas_api_base_url + '/health' }}`, replacing the path as needed. Run that config node before each request branch. [n8n node output expressions](https://docs.n8n.io/code/builtin/output-other-nodes/)

## Set up the HTTP Request nodes

Create a **Generic Credential Type → Header Auth** credential for each role you use. Set **Name** to `Authorization` and **Value** to `Bearer <API token>`. Select the operator credential for intake and the scoped application credential for other authenticated nodes. Add the header `ngrok-skip-browser-warning` with value `true` to each HTTP Request node. Keep the token in n8n's credential store. [HTTP Request node](https://docs.n8n.io/integrations/builtin/core-nodes/n8n-nodes-base.httprequest/) · [ngrok client header](https://ngrok.com/docs/faq/browser-warning)

| Request | Method and path appended to the base URL | Credential and input |
| --- | --- | --- |
| Health | GET `/health` | Authentication None. Expect HTTP 200 and `{"status":"ok"}`. |
| Intake | POST `/ingest` | Operator. Enable **Send Body**, choose **JSON**, and use the intake example. Reuse the original `request_id` on retry. |
| Context | GET `/employees/EMP001/context` | Application. Use the employee ID in the path. Set `as_of` via **Send Query Parameters** if needed. n8n handles URL encoding. |
| Evidence | POST `/retrieve` | Application. Send the retrieval JSON with employee ID, query, and optional cutoff and limit. |
| Capacity | POST `/availability/events` | Application. Send the event JSON with Monday-start weeks. Reuse the event ID and body on retry. |
| Audit | POST `/audit` | Application. Send the audit example with the original request ID and timestamp on retry. |

Set **Response Format** to JSON. To branch on HTTP errors, enable **Include Response Headers and Status** and **Never Error** in response options, then check `statusCode` and `body`. Intake quarantine returns HTTP 200, so branch on `body.quality_status` (or `$json.quality_status` for body-only output). Treat 401/403 as credential or scope problems, 404 as missing data, and 409 as quarantine or conflict based on the response payload. Keep `X-Request-ID` for support. Retry timeouts and 503s with bounded backoff. Use a 60-second timeout for intake in the demo. [API contract](../../docs/api_contract.md)

For a first check from n8n Cloud, execute health, then fetch the EMP001 context and submit the EMP003 retrieval example. Compare the status and JSON with the payloads below.

## Actual examples

The [examples folder](examples/) contains JSON captured over HTTP. Contexts use the pre-event cutoff `2027-01-04T09:00:00+05:30`. Availability events use the later logical timestamp and demonstrate decimal hours and zero capacity. Use the context's `dataset_version` and `feature_version` in downstream audit or plan references.

| Scenario | Intake | Context | Semantic retrieval | Capacity event |
| --- | --- | --- | --- | --- |
| EMP001 · Onboarding | [Request](examples/ingest_EMP001_request.json) / [Response](examples/ingest_EMP001_response.json) | [JSON](examples/context_EMP001.json) | [Request](examples/retrieve_EMP001_request.json) / [Response](examples/retrieve_EMP001_response.json) | [Request](examples/availability_EMP001_request.json) / [Response](examples/availability_EMP001_response.json) |
| EMP002 · Promotion | [Request](examples/ingest_EMP002_request.json) / [Response](examples/ingest_EMP002_response.json) | [JSON](examples/context_EMP002.json) | [Request](examples/retrieve_EMP002_request.json) / [Response](examples/retrieve_EMP002_response.json) | [Request](examples/availability_EMP002_request.json) / [Response](examples/availability_EMP002_response.json) |
| EMP003 · Stack-shift PoC | [Request](examples/ingest_EMP003_request.json) / [Response](examples/ingest_EMP003_response.json) | [JSON](examples/context_EMP003.json) | [Request](examples/retrieve_EMP003_request.json) / [Response](examples/retrieve_EMP003_response.json) | [Request](examples/availability_EMP003_request.json) / [Response](examples/availability_EMP003_response.json) |

[Malformed request](examples/ingest_EMP004_request.json) · [Quarantine response](examples/ingest_EMP004_response.json) · [401 response](examples/error_unauthenticated.json) · [403 response](examples/error_out_of_scope.json) · [Audit request](examples/audit_request.json) · [Audit response](examples/audit_response.json)

Live interactive OpenAPI is at `/docs` on the service host. The machine-readable contract is at `/openapi.json`; a [captured copy](openapi.json) is included.

## Optional supplementary batch

Use the [Compose setup instructions](../../SETUP.md#optional-supplementary-employees) to publish `d002`. Extend the scope of the n8n credential to EMP005–EMP007. The no-body context requests and JSON retrieval examples are in the [supplement examples](supplement/README.md). The default `d001` examples above use the original scenario data.

## Verify over HTTP

For an isolated demo runtime, set `AAS_VERIFY_OPERATOR_TOKEN` and `AAS_VERIFY_APP_TOKEN` from separate credentials. The application credential needs EMP001–EMP003 and excludes EMP004. Run from the project root.

```sh
python integration/n8n/verify_http.py --url http://127.0.0.1:8000/api/v1
docker compose restart data-api
docker compose up -d --wait
python integration/n8n/verify_http.py --url http://127.0.0.1:8000/api/v1 --replay-only
```

The script writes demo events and intake receipts to the selected runtime. Use `--export integration/n8n/examples` to regenerate the example bodies. The verification client exercises the same HTTP contract as n8n nodes. Application workflows and business scheduling belong to the separate Application Engineering implementation.
