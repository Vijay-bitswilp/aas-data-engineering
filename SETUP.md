# Run AAS Data Engineering and connect n8n Cloud

The laptop runs Docker Compose and the ngrok agent. n8n Cloud sends HTTPS requests through ngrok to FastAPI on the laptop. SQLite, DuckDB, Parquet and local Qdrant stay inside the Data Engineering service.

## 1. Install the prerequisites

Install Git, Python 3, Docker with Compose v2, and the ngrok agent. Start Docker and confirm that `docker compose version` succeeds. Create an ngrok account and have access to the team's n8n Cloud workspace. The ngrok free plan provides an assigned development domain for this demo. [ngrok installation](https://ngrok.com/download) · [Free-plan limits](https://ngrok.com/docs/pricing-limits/free-plan-limits)

## 2. Clone and configure the repository

Replace `<repository-url>` with the URL the team shares after publication. The commands use a POSIX shell. On Windows, Git Bash can run these commands with Docker Desktop running.

```sh
git clone '<repository-url>' aas-data-engineering
cd aas-data-engineering
python3 scripts/init_env.py
```

The script creates a private `.env` from [.env.example](.env.example) and generates two distinct bearer tokens. The `intake` credential is an operator. The `n8n` credential can access EMP001–EMP003. Open your local `.env` to copy each token into the corresponding n8n credential. You can also copy the template and populate `AAS_API_KEYS_JSON` manually. Keep the API keys and the ngrok authtoken in your local configuration and credential store.

Keep `AAS_BIND_HOST=127.0.0.1`. The default `AAS_PORT` is `8000`. If the port is busy, change `AAS_PORT` and substitute that port in the commands below. The remaining defaults select the synthetic inputs and their demonstration cutoff. Leave `HF_HUB_OFFLINE=0` until the first startup has cached the model.

## 3. Start Docker Compose and check health

```sh
docker compose up --build -d --wait --wait-timeout 300
curl --fail --show-error http://127.0.0.1:8000/api/v1/health
```

Expect `{"status":"ok"}`. First startup downloads the pinned CPU MiniLM model, ingests the synthetic dataset, materializes the three feature snapshots, and indexes approved chunks in local Qdrant. Docker volumes retain the runtime artifacts and model cache. Later starts use the cached model. The download and image build need internet access on the first run.

## 4. Start ngrok and copy the public URL

Run ngrok on the host. It can forward directly to the loopback port, and the authtoken stays in the ngrok agent's local configuration. A Compose sidecar would also work, with additional container wiring and secret configuration. Only the FastAPI port is published and used as the upstream.

In a separate Bash terminal, enter the authtoken from your ngrok dashboard when prompted.

```bash
read -r -s -p 'ngrok authtoken: ' AAS_NGROK_TOKEN
printf '\n'
ngrok config add-authtoken "$AAS_NGROK_TOKEN"
unset AAS_NGROK_TOKEN
ngrok http http://127.0.0.1:8000
```

Copy the HTTPS address on the `Forwarding` line. Append `/api/v1` to obtain the API base URL. Keep Docker Compose and ngrok running while n8n Cloud uses the API. [ngrok CLI quickstart](https://ngrok.com/docs/gateway/endpoints/agent-cli-quickstart)

```bash
AAS_PUBLIC_BASE_URL='https://your-assigned-domain.ngrok-free.app/api/v1'
curl --fail --show-error -H 'ngrok-skip-browser-warning: true' "$AAS_PUBLIC_BASE_URL/health"
```

Expect `{"status":"ok"}` over HTTPS. A successful health response followed by HTTP 401 on an employee context request without a bearer confirms that the request reaches FastAPI and the authentication boundary is active. [ngrok client header](https://ngrok.com/docs/faq/browser-warning)

## 5. Connect n8n Cloud and try the scenarios

Store the public base URL in n8n using the [shared URL configuration](integration/n8n/README.md#configure-the-public-base-url-once). Add two Generic Credential Type → Header Auth credentials with header name `Authorization` and value `Bearer <API token>`. The n8n HTTP Request node should also send `ngrok-skip-browser-warning: true`. Use the scoped n8n token for context, retrieval, availability, and audit. Use the operator token for intake.

1. Execute the health HTTP Request node. Confirm the JSON response.
2. Call context for EMP001, EMP002, and EMP003 as of `2027-01-04T09:00:00+05:30`. Their expected fitment scores are `0.4444`, `0.625`, and `0.4444`.
3. Send the EMP003 retrieval example. The PoC brief `DOC004` should rank first.
4. Send the EMP004 intake example with the operator token. The response reports `quality_status: quarantined` and `MISSING_JD_VERSION`.
5. Send the EMP001 availability example. Check the 1.5-hour weekly override, new feature version, and unchanged fitment. Replaying the same event returns the original response.

See [all six node configurations and captured payloads](integration/n8n/README.md).

## 6. Restart, stop, or troubleshoot

```sh
docker compose ps
docker compose logs --tail=100 data-api
docker compose restart data-api
docker compose up -d --wait --wait-timeout 300
docker compose stop
```

Start again with `docker compose up -d --wait --wait-timeout 300`. The runtime and cache volumes persist across stops and restarts. Stop ngrok with Ctrl+C. If the forwarded URL changes, update the shared n8n base URL and run the health request again.

| Symptom | Check |
| --- | --- |
| Startup takes longer on the first run | Watch the service logs for the model download and initialization. Confirm the laptop can reach the container registries and Hugging Face and that `HF_HUB_OFFLINE=0` for the initial download. |
| Local health works but public health fails | Confirm the ngrok agent is running and its upstream points to the active host port. |
| n8n receives a browser warning page | Add the `ngrok-skip-browser-warning` request header. |
| 401 or 403 from FastAPI | Check the bearer secret for 401. For 403, check the credential's role and employee scope. |
| A dated context is unavailable | Use the demo cutoff given above. An unknown employee or a cutoff with unavailable evidence returns 404. |
| Quarantine or conflict | Check the HTTP status and payload. Intake quarantine returns 200 with `quality_status: quarantined`. A quarantined context returns 409. A conflicting reuse of an event ID also returns 409 with an error code. |

Run the [HTTP verifier](integration/n8n/README.md#verify-over-http) to check the whole demo on the laptop. It can also target the public HTTPS base URL once the tunnel is up.


## Optional supplementary employees

A fresh Compose runtime starts with `d001`. To add the three supplementary employees, first start the baseline using the steps above. The [supplementary source batch](data/synthetic/d002_supplement.json) adds EMP005 (onboarding), EMP006 (promotion) and EMP007 (observability PoC). It uses the existing JDs, matrices, catalogue and rubrics and includes additional employee-scoped evidence.

To let the scoped n8n credential access the new profiles, add `EMP005`, `EMP006` and `EMP007` to that credential's `employees` list in `.env`. Keep its existing token and role. Then run these commands from the repository root.

```sh
docker compose up --build -d --wait --wait-timeout 300
docker compose stop data-api
docker compose run --rm -T data-api python -m aas_data.supplement
docker compose up -d --wait --wait-timeout 300
```

The loader appends the supplementary records to the retained baseline input for the new `d002` release. It uses the original ingestion and release checks. Expect six accepted employees, EMP004 still quarantined, six feature snapshots at the supplementary cutoff, and the new evidence in Qdrant. Repeating the command returns `replayed` and reuses the stored dataset and index.

The loader accepts an active `d001` or `d002`. If a previous API demonstration activated another dataset version, switch back to `d001` first. Use the same commands below to restore the original baseline after the supplementary demo. The service will keep the retained releases and snapshots for historical reads.

```sh
docker compose stop data-api
docker compose run --rm -T data-api python -m aas_data.service activate d001
docker compose up -d --wait --wait-timeout 300
```

Request the supplemental contexts at `2027-01-11T09:00:00+05:30`. To reproduce an original snapshot, include `dataset_version=d001` and `as_of=2027-01-04T09:00:00+05:30` on the context request. The supplemental [n8n examples](integration/n8n/supplement/README.md) include the captured context and retrieval JSON.

## GitHub file selection

Include source, packaging files, the environment template, tests, Markdown documentation, synthetic inputs in `data/`, mocks, and the captured API examples. Keep the generated `.env`, ngrok credentials, databases, vector indexes, caches, logs, virtual environments and the original course and team reference files in their local locations. Compose creates runtime artifacts and model files from the published source.
