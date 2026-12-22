#!/usr/bin/env bash
set -euo pipefail

ROUTES=$(/opt/venv-collector/bin/python -c "import json; print(' '.join(json.load(open('data/config/pilot_100_routes.json'))['routes']))")

echo "Starting 100-route BMTC live collector..."
/opt/venv-collector/bin/python src/collect_combined.py \
  --routes $ROUTES \
  --duration 0 \
  --poll-interval 60 \
  --min-vehicle-interval 120 \
  --checkpoint-interval 300 &

echo "Starting FastAPI + NiceGUI dashboard on port ${PORT:-8000}..."
export PYTHONPATH=src
exec /opt/venv-dashboard/bin/uvicorn api:app --host 0.0.0.0 --port "${PORT:-8000}"

