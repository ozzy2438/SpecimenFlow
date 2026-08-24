# AWS evidence

Measured 2026-08-24 in **ap-southeast-2**, account **016365604217**. Numbers come from the files in this directory, not estimates.

Two live ingest runs after `aws login` (profile `default`):

| Run | Git | What happened |
| --- | --- | --- |
| 1 | `b6f2576` on `main` | First S3 land + 50-event Kinesis → Lambda JSONL → warehouse consume |
| 2 | `973955c` on `main` | Second land prefix + another 50 Kinesis events; consume upserted 50 and skipped the already-ingested object |

`bash scripts/aws_live_path.sh` is the repeatable path (`APPLY_TERRAFORM=1` attaches the pipeline IAM role and TLS bucket policy; RDS stays off).

```bash
bash scripts/aws_login.sh
aws sts get-caller-identity --profile default --region ap-southeast-2
bash scripts/aws_live_path.sh
```

`--remote` only if this Mac cannot bind `127.0.0.1`. Paste the full displayed blob (`Y29kZT1…`); do not decode it.

## This directory

| File | Content |
| --- | --- |
| `sts_identity.json` | Caller account `016365604217` |
| `land.json` | Demo gzip SHA-256 land to `s3://specimenflow-raw-016365604217/raw/mimic-iv-demo/...` |
| `replay.json` | Kinesis `emitted: 50` |
| `s3_stream.txt` | Lambda JSONL under `stream/lab-events/` |
| `consume.json` | Warehouse consume (`upserted: 50` on the new object) |
| `s3_object_ingest.txt` | Idempotent keys in `ops.s3_object_ingest` |
| `kinesis_describe.json` | Stream `specimenflow-lab-events` |
| `lambda_logs.txt` | `/aws/lambda/specimenflow-kinesis-to-s3` |
| `cloudwatch_labevents.json` | `LabEventsAccepted` = 50 |
| `ecr_push.txt` | `specimenflow-pipeline:live` digest |
| `terraform_iam_apply.txt` | Apply with `enable_rds=false`; `pipeline_role_arn` in outputs |
| `warehouse_stream_count.txt` | `raw.stream_lab_events` count after consume |

Warehouse fact grain stays unique on `labevent_id`; a 50-event replay of already-loaded MIMIC rows does not inflate the 107,727 demo count.

## Resources

| Resource | Value |
| --- | --- |
| Account | 016365604217 |
| Region | ap-southeast-2 |
| S3 bucket | specimenflow-raw-016365604217 |
| Kinesis | specimenflow-lab-events |
| Lambda | specimenflow-kinesis-to-s3 |
| Secret | `specimenflow/warehouse` in Secrets Manager |
| ECR | `016365604217.dkr.ecr.ap-southeast-2.amazonaws.com/specimenflow-pipeline` |
| Pipeline role | `arn:aws:iam::016365604217:role/specimenflow-pipeline` |
| RDS | not created (`enable_rds=false`; Compose Postgres on host **55470** is the warehouse) |

Kinesis (1 provisioned shard) is the main meter. Destroy when the demo is finished:

```bash
eval "$(aws configure export-credentials --profile default --format env)"
docker run --rm \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  -e AWS_DEFAULT_REGION=ap-southeast-2 \
  -v "$PWD/infra":/infra \
  -w /infra/terraform \
  hashicorp/terraform:1.15.9 \
  destroy -input=false -auto-approve -var='enable_rds=false'
```
