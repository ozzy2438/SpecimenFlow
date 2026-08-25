#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
python3.12 -m venv .venv
# shellcheck disable=SC1091
source .venv/bin/activate
pip install -e ".[dev,transform,aws]"
docker compose up -d postgres
until docker compose exec -T postgres pg_isready -U specimenflow -d warehouse; do sleep 2; done
specimenflow migrate
specimenflow run-all --source "${1:-fixtures}"
