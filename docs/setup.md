# Setup

## Prerequisites

- Docker Desktop / Docker Engine with Compose v2
- Python 3.12
- AWS CLI v2 and profile `default` if you are applying Terraform
- Region **ap-southeast-2**

## Local warehouse

```bash
git clone https://github.com/ozzy2438/SpecimenFlow.git
cd SpecimenFlow
cp .env.example .env
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev,transform]"

docker compose up -d postgres
# host port is 55470 by default so it does not collide with a local Postgres
until docker compose exec -T postgres pg_isready -U specimenflow -d warehouse; do sleep 2; done

specimenflow migrate
specimenflow run-all --source fixtures   # CI-sized
specimenflow run-all --source demo       # downloads MIMIC-IV Demo v2.2 (~2 MB gzip)
specimenflow evidence --source demo
specimenflow optimize-sql
pytest
```

`run-all --source demo` stores extracts under `data/raw/` (gitignored). Tiny schema-compatible fixtures live in `tests/fixtures/mimic/hosp/` for CI.

## Airflow and Metabase

If `docker compose pull` fails with a locked macOS keychain (`credsStore` / `user interaction`), pull through the Engine API instead:

```bash
chmod +x scripts/docker_engine_pull.sh
bash scripts/docker_engine_pull.sh metabase/metabase:v0.51.2
bash scripts/docker_engine_pull.sh apache/airflow:2.9.3-python3.12
docker compose up -d postgres metabase
docker compose up --build airflow-init
docker compose up -d airflow-webserver airflow-scheduler
specimenflow setup-metabase
```

- Airflow: http://localhost:8080 — `airflow` / `airflow`
- Metabase: http://localhost:3000 — `admin@specimenflow.local` / `SpecimenFlowAdmin1`

Dashboard SQL is stored in `analytics/metabase/dashboards.json` (full serialization) and `native_questions.json`. Recreate boards with `specimenflow setup-metabase`, or export the catalog without a running UI:

```bash
specimenflow setup-metabase --catalog-only
specimenflow verify-dashboards   # executes every catalog query against the warehouse
```

## AWS (optional, real services)

```bash
aws sts get-caller-identity --profile default
# expect account 016365604217

bash scripts/package_lambda.sh
cd infra/terraform
../../.tools/terraform init
../../.tools/terraform apply -auto-approve
```

Default `enable_rds = false`. Set it to `true` only if you accept a small RDS bill. Then set `S3_BUCKET` and `REPLAY_MODE=kinesis` in `.env`.

Never commit `.env`, Terraform state, or MIMIC extracts.
