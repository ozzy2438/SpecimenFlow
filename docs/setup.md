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
pip install -e ".[dev,transform,aws]"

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

`aws login` opens a **session picker**. Click the existing console session for account `016365604217`. Same-device login then returns to `127.0.0.1` and finishes on its own. If you use `--remote`, paste the full displayed blob (it starts with `Y29kZT1`) — do not base64-decode it.

```bash
bash scripts/aws_login.sh
aws sts get-caller-identity --profile default --region ap-southeast-2
# expect account 016365604217

# Provider uses exported env credentials (no named-profile pin), so this
# works from Docker without mounting ~/.aws:
eval "$(aws configure export-credentials --profile default --format env)"
docker run --rm \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  -e AWS_DEFAULT_REGION=ap-southeast-2 \
  -v "$PWD/infra":/infra \
  -w /infra/terraform \
  hashicorp/terraform:1.15.9 \
  apply -input=false -auto-approve -var='enable_rds=false'
```

Default `enable_rds = false`. Set it to `true` only if you accept a small RDS bill. Then set `S3_BUCKET=specimenflow-raw-016365604217` and `REPLAY_MODE=kinesis` in `.env`.

Limited live check (50 events onto Kinesis, Lambda JSONL, consume):

```bash
bash scripts/aws_live_path.sh
```

Never commit `.env`, Terraform state, or MIMIC extracts.
