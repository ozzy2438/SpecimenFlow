# SpecimenFlow

Laboratory operations data platform. Public **MIMIC-IV Demo v2.2** events land in S3 (or local raw), load into PostgreSQL, replay through Kinesis (or a local inbox), and publish dimensional marts to Metabase.

This repository is meant to be taken over by a data team: small surface area, tested loads, and measured evidence. It is not a tutorial dump and it does not add Spark, Kubernetes, or ML.

**Simple → Reliable → Observable → Reproducible → Production-ready.**

![SpecimenFlow architecture](docs/architecture.svg)

## What you get

```
MIMIC-IV Demo (hosp)
        │
        ▼
  download + SHA-256 land
        │
        ├─► S3 raw/   (immutable, versioned, private)     [AWS]
        └─► data/raw/ (local equivalent)
                │
                ▼
        PostgreSQL raw.*  (idempotent COPY)
                │
                ▼
     Kinesis replay  ──► Lambda ──► S3 stream/            [AWS]
        or local inbox (same JSON contract)
                │
                ▼
     raw.stream_lab_events + ops.quarantine_* + ops.event_latency
                │
                ▼
     dbt  dims / fct_lab_event / marts
                │
                ▼
     Metabase dashboards + Airflow DAG
```

Default AWS region is **ap-southeast-2**. Airflow and Metabase run on Docker Compose. Terraform creates S3, Kinesis, Lambda, CloudWatch, Secrets Manager, ECR, and optional RDS PostgreSQL.

## Data

| Source | Use |
| --- | --- |
| [MIMIC-IV Demo v2.2](https://physionet.org/content/mimic-iv-demo/2.2/) | Public ODbL extract used by this project |
| [labevents](https://mimic.mit.edu/docs/IV/modules/hosp/labevents.html) | Measurement grain (`labevent_id`, `specimen_id`, `itemid`, `charttime`, `storetime`, `priority`) |
| Full MIMIC-IV v3.1 | Only if you have PhysioNet credentialing, CITI, and a signed DUA. Never commit restricted files. |

Clinical timestamps are **not rewritten**. Replay adds `replay_event_time`, `ingested_at`, and `warehouse_available_at` next to `source_event_time` (charttime).

## Quick start (local warehouse)

Requires Docker, Python 3.12, and ~2 GB disk. Compose publishes Postgres on **55470** so it does not collide with a local 5432.

```bash
cp .env.example .env
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev,transform,aws]"

docker compose up -d postgres
specimenflow migrate
specimenflow run-all --source demo          # downloads MIMIC-IV Demo, loads, replays, dbt
specimenflow evidence --source demo         # writes evidence/latest.md from real queries
specimenflow optimize-sql                   # EXPLAIN ANALYZE before/after
```

Fixture-only path (CI, no PhysioNet download):

```bash
specimenflow run-all --source fixtures
pytest
```

Airflow (http://localhost:8080, `airflow` / `airflow`) and Metabase (http://localhost:3000):

```bash
docker compose up -d postgres metabase
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler
specimenflow setup-metabase
```

## Repository map

| Path | Role |
| --- | --- |
| `src/specimenflow/` | Download, S3 land, idempotent load, replay, consume, evidence |
| `warehouse/ddl/` | Raw, ops, quarantine, audit, latency tables |
| `transform/` | dbt Core project (dims, fact, marts, tests) |
| `orchestrate/dags/` | Airflow DAG wrapping the same Python package |
| `infra/terraform/` | S3, Kinesis, Lambda, RDS, Secrets, ECR, CloudWatch |
| `analytics/metabase/` | Dashboard question catalog / API export |
| `tests/` | Unit tests + Postgres integration tests |
| `evidence/` | Measured run output (never hand-edited numbers) |
| `.github/workflows/ci.yml` | lint, pytest, dbt, Docker build |

## Warehouse model

Dimensions: `dim_encounter`, `dim_specimen`, `dim_test`, `dim_location`, `dim_service`, `dim_priority`.

Fact: `fct_lab_event` (one row per `labevent_id`, critical quarantine excluded).

Marts:

- `mart_lab_turnaround` — P50/P90/P95 TAT, STAT/ROUTINE, SLA breach
- `mart_live_operations` — last-hour replay window, SLA-at-risk
- `mart_data_quality` — source vs fact vs quarantine, duplicates
- `mart_pipeline_health` — freshness, P95 latency, inbox backlog

SLA defaults: STAT 60 minutes, ROUTINE 240 minutes, measured as `storetime - charttime`.

## Production behaviour

| Failure | Behaviour |
| --- | --- |
| Duplicate file / replay | `ON CONFLICT DO NOTHING`; unique `labevent_id` |
| Late event | Same upsert; clinical `source_event_time` unchanged |
| Malformed payload | `ops.quarantine_lab_event` (`critical`); not loaded to facts/marts |
| Missing encounter | Allowed (outpatient labs); `encounter_key` null |
| Task / network blip | Tenacity backoff; Airflow retries 3× with exponential backoff |
| Consumer restart | Inbox `FOR UPDATE SKIP LOCKED`; already-landed keys are no-ops |

Secrets stay in environment variables or AWS Secrets Manager. IAM for Lambda is Kinesis-read + `s3:PutObject` on `stream/*` + logs.

## Evidence

`specimenflow evidence` runs a real workload (full demo or fixtures), including a second replay, a malformed record, a consumer restart, dbt tests, and dashboard query timings. Results land in `evidence/latest.md` and `evidence/latest.json`.

**README does not invent metrics.** Copy of `evidence/latest.md` from the 2026-08-24 demo run (MIMIC-IV Demo v2.2, 107,727 lab events, duplicate replay + consumer restart):

| Metric | Measured | Target |
| --- | --- | --- |
| Duplicate business records | 0 | 0 |
| Unexplained source→warehouse rows | 0 | 0 |
| Reconciliation explainable | true | true |
| Critical DQ in marts | 0 | 0 |
| P95 event → dashboard | **239.6 s** | < 300 s |
| TAT dashboard query | **26.2 ms** | < 3 s |
| Live / DQ / health queries | **0.7 / 0.4 / 0.3 ms** | < 3 s |
| Restart/retry unexplained loss | **0** (second consume empty) | 0 |
| dbt tests | **29/29 pass** | all pass |

SQL `EXPLAIN ANALYZE` before/after a covering index: **79.5 ms seq scan → 63.3 ms index-only scan**. See [`evidence/sql/README.md`](evidence/sql/README.md).

## AWS

```bash
bash scripts/aws_login.sh   # click the existing console session, then wait
aws sts get-caller-identity --profile default --region ap-southeast-2
eval "$(aws configure export-credentials --profile default --format env)"
docker run --rm \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  -e AWS_DEFAULT_REGION=ap-southeast-2 \
  -v "$PWD/infra":/infra \
  -w /infra/terraform \
  hashicorp/terraform:1.15.9 \
  apply -input=false -auto-approve -var='enable_rds=false'
bash scripts/aws_live_path.sh
```

That apply creates S3, Kinesis (1 shard), Lambda, Secrets Manager, ECR, CloudWatch, and a least-privilege pipeline role. RDS stays off unless you pass `-var='enable_rds=true'` (`db.t4g.micro`, reachable only from `allowed_cidr`). Destroy with the same Docker/credentials pattern when you are done — Kinesis provisioned mode is the main meter.

`aws_live_path.sh` lands MIMIC-IV Demo gzip to `s3://$S3_BUCKET/raw/`, replays 50 events onto Kinesis, waits for Lambda JSONL under `stream/lab-events/`, and `specimenflow consume`s those objects into the warehouse (idempotent per S3 key).

## Docs

- [Architecture](docs/architecture.md)
- [Setup](docs/setup.md)
- [Data model](docs/data_model.md)
- [Runbook](docs/runbook.md)
- [Production readiness](docs/production_readiness.md)

## License

Code is MIT. MIMIC-IV Demo remains under the PhysioNet / ODbL terms. Do not publish restricted patient-level files.
