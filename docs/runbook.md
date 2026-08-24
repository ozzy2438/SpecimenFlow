# Runbook

## Daily / on-demand pipeline

```bash
source .venv/bin/activate
docker compose up -d postgres
specimenflow run-all --source demo
```

Airflow DAG `specimenflow_lab_ops` wraps the same steps (`max_active_runs=1`, every 15 minutes). Compose creates it **paused** so a local CLI `run-all` is not fighting a scheduler replay of the full demo. Unpause in the UI when you want the schedule.

## Replay onto AWS Kinesis

1. `terraform apply` in `infra/terraform`
2. Put the bucket name in `.env` as `S3_BUCKET`
3. `REPLAY_MODE=kinesis`
4. `specimenflow land --source demo` then `specimenflow load-raw --source demo` then `specimenflow replay`
5. Wait a few seconds for Lambda, then `specimenflow consume` (pulls S3 JSONL + local inbox)

Lambda writes accepted JSONL to `s3://$S3_BUCKET/stream/lab-events/` and rejects to `quarantine/lab-events/`. Then run `specimenflow consume`, which loads those objects into `raw.stream_lab_events` (idempotent on `s3_key` via `ops.s3_object_ingest`). CloudWatch namespace: `SpecimenFlow`.

Limited live check (50 events) after `aws login`:

```bash
bash scripts/aws_login.sh
# click the existing console session, wait until STS works
aws sts get-caller-identity --profile default --region ap-southeast-2
bash scripts/aws_live_path.sh
```

## Quarantine

```sql
SELECT severity, reason_code, count(*)
FROM ops.quarantine_lab_event
GROUP BY 1, 2
ORDER BY 3 DESC;
```

Critical reasons (`missing_labevent_id`, `malformed_timestamp`, …) never reach `fct_lab_event`. Warnings are recorded but the row still loads.

## Reconciliation failed

`ops.reconciliation.explainable = false` means extra facts or duplicate business keys. Do not rebuild marts until the delta is understood. Formula is stored on the row.

## Consumer stuck

```sql
SELECT count(*) FROM raw.stream_inbox WHERE processed_at IS NULL;
SELECT * FROM raw.stream_inbox WHERE process_error IS NOT NULL LIMIT 50;
```

Re-run `specimenflow consume`. `SKIP LOCKED` makes this safe with the scheduler.

## Warehouse unreachable

Loader, consumer, and dbt use Tenacity backoff. Airflow retries three times with exponential backoff. Temporary Postgres or network errors should not drop already-landed `labevent_id`s.

## Destroy AWS demo resources

```bash
cd infra/terraform
terraform destroy
```

Leave RDS disabled unless you accepted the instance charge. S3 versioning retains raw objects until the bucket is emptied and deleted.

## Metabase blank live dashboard

`mart_live_operations` is the last `live_window_minutes` (default 60) of `replay_event_time`. After a historical replay those rows are "live" for an hour of wall clock. Re-run replay or widen the dbt var if you need a longer window.
