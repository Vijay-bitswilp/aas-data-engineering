# AAS Data Engineering

Phases 1–4 of the BITS Pilani Architecting AI Systems assignment. This project supplies synthetic source data, typed schemas, local ingestion and quality gates, a versioned feature store, and semantic retrieval for onboarding, internal promotion and a temporary work-stack PoC.

## Run on a laptop

```sh
python3 scripts/init_env.py
docker compose up --build -d --wait --wait-timeout 300
curl --fail --show-error http://127.0.0.1:8000/api/v1/health
```

First startup caches the pinned MiniLM model, ingests the synthetic fixtures and builds the feature store and local Qdrant index. See [SETUP.md](SETUP.md) for GitHub clone, ngrok, and n8n Cloud instructions, and the [integration package](integration/n8n/README.md) for all six API requests.

## Run locally

From `bits_aas/data_ingestion`, use Python 3.11–3.13. The verified environment is recorded in the [traceability checklist](docs/traceability.md).

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest
aas-data ingest
```

`aas-data ingest` publishes the validated batch and a quarantine report. It accepts EMP001–EMP003 and quarantines EMP004. See [ingestion and governance](docs/ingestion.md) for the output layout, quality rules, privacy controls, replay and corrections.

The Phase 1 smoke command reads the checked-in fixtures and writes to `data/runtime`. Set `AAS_DATA_ROOT` to use a separate directory. The environment template lists the supported variable. Relative paths are resolved from the working directory.

```sh
AAS_DATA_ROOT=/tmp/aas-data-demo aas-data smoke
```

| Output | What it contains |
| --- | --- |
| `bronze/d001.json` | The unchanged structured fixture payloads for all four employee records in a versioned, SHA-256-identified JSON envelope |
| `silver/employees.parquet` | A typed index of the three valid employees and their source metadata, with timestamps normalized to UTC |
| `olap.duckdb` | An `employees` analytical table built from Parquet. The smoke summary reports the count for each scenario. |
| `operations.sqlite3` | Dataset metadata, three employee index entries, three feature definitions, and an empty feature snapshot table |

Rerun the command against the same fixtures to verify repeatable output. Use a new dataset version for changes to the structured fixture payload. The five evidence documents are checked-in sources referenced by the dataset manifest. Phase 4 exposes the pipeline through FastAPI.

## Run Phase 3 features and retrieval

Use the published `d001` batch from `aas-data ingest`. Commands take an offset-aware cutoff.

```sh
aas-data features --as-of 2027-01-04T09:00:00+05:30
aas-data context --employee-id EMP001 --as-of 2027-01-04T09:00:00+05:30
aas-data context --stored --employee-id EMP001 --as-of 2027-01-04T09:00:00+05:30
```

For local embeddings, install the CPU PyTorch build first and add the project's vector dependencies. Cache the pinned model once. The runtime loads only local assets.

```sh
python -m pip install --index-url https://download.pytorch.org/whl/cpu 'torch==2.7.1'
python -m pip install -e '.[api,test,vectors]'
hf download sentence-transformers/all-MiniLM-L6-v2 \
  --revision c9745ed1d9f207416be6d2e6f8de32d1f16199bf \
  --include '*.json' 'vocab.txt' 'model.safetensors'
export HF_HUB_OFFLINE=1 OMP_NUM_THREADS=2
aas-data index
aas-data retrieve --employee-id EMP003 --as-of 2027-01-04T09:00:00+05:30 \
  --query "How can I correlate traces across Kubernetes services?" --top-k 2
python -m pytest -q
```

The vector integration tests need the optional dependencies and model cache. The feature, ingestion and storage tests can run with the base test extra. See the [feature formulas and metadata](docs/feature_definitions.md), [generated JSON outputs](samples/phase3/README.md) and [API decisions](docs/api_contract.md).

## Synthetic data

- **EMP001 · Onboarding.** API developer resume, interview evidence, FastAPI and Docker skills, Week-1 expectations and a release crunch that later cuts learning time.
- **EMP002 · Internal promotion.** Current and senior target JDs, competency matrices, appraisal and 360 feedback, project delivery evidence, a rotational shift and approved leave.
- **EMP003 · Stack shift.** Temporary observability PoC with a Kubernetes and OpenTelemetry target, meeting notes, a sandbox deadline and a milestone-related capacity reduction.
- **EMP004 · Malformed fixture.** Missing `role_version`. Ingestion quarantines it with `MISSING_JD_VERSION`. The accepted Silver and DuckDB records exclude it.

The records and evidence are fictional. [Architecture](docs/architecture.md) describes source provenance and storage boundaries.

## Handoff mocks for Application Engineering

Use these JSON files as static fixtures when developing n8n nodes. The deployed API and captured responses are described in the integration package. The mocks are hand-authored and validated against the handoff keys and synthetic source links. The quarantine sample is separate.

| Example | Fixture |
| --- | --- |
| Onboarding | [context_onboarding.json](mock/context_onboarding.json) |
| Promotion | [context_promotion.json](mock/context_promotion.json) |
| Stack shift | [context_stack_shift.json](mock/context_stack_shift.json) |
| Quarantine | [ingest_quarantined.json](mock/ingest_quarantined.json) |

See the [fixture conventions and open API decisions](docs/api_contract.md), [rubric traceability](docs/traceability.md), and [approved implementation plan](AAS_DATA_ENGINEERING_PLAN.md).
