#!/bin/sh
set -eu
python -m aas_data.model_cache
export HF_HUB_OFFLINE=1
exec uvicorn aas_data.api:create_app --factory --host 0.0.0.0 --port 8000 --workers 1 --no-access-log
