# AWS evidence

Measured in **ap-southeast-2**, account **016365604217**. Numbers come from the files in this directory, not estimates.

Live ingest runs after `aws login` (profile `default`):

| Run | When | What happened |
| --- | --- | --- |
| 1 | 2026-08-24 | First S3 land + 50-event Kinesis → Lambda JSONL → warehouse consume (`upserted: 50`) |
| 2 | 2026-08-24 | Second land prefix + another 50 Kinesis events; consume upserted 50 and skipped the already-ingested object |
| 3 | 2026-08-25 | Third land prefix `20260825T013634Z` + 50 Kinesis events. Lambda wrote `stream/lab-events/2026/08/25/75dfc6e8-….jsonl`. CloudWatch `LabEventsAccepted` = **50**. Warehouse consume: **upserted 0 / skipped 52** because those `labevent_id`s already exist (first-write-wins) and two older S3 keys are already in `ops.s3_object_ingest`. Stream/fact count stayed **107,727 / 0 duplicates**. ECR push `specimenflow-pipeline:live` digest `sha256:285f8034d981c0bd310c93c197311b3b4b3526afbbaff09cad2d734733e38c5b`. |

`bash scripts/aws_live_path.sh` is the repeatable path. `APPLY_TERRAFORM` defaults to 1 only when `infra/terraform/terraform.tfstate` exists (otherwise 0, so a fresh clone does not recreate live resources). RDS stays off.

The wait loop looks for a **new** JSONL object after replay, not any historical `stream/` file.

```bash
bash scripts/aws_login.sh
aws sts get-caller-identity --profile default --region ap-southeast-2
eval "$(aws configure export-credentials --profile default --format env)"
bash scripts/aws_live_path.sh
```

`--remote` only if this Mac cannot bind `127.0.0.1`. Paste the full displayed blob (`Y29kZT1…`); do not decode it.

## This directory

| File | Content |
| --- | --- |
| `sts_identity.json` | Caller account `016365604217` |
| `land.json` | Demo gzip SHA-256 land to `s3://specimenflow-raw-016365604217/raw/mimic-iv-demo/...` |
| `replay.json` | Kinesis `emitted: 50` |
| `s3_stream.txt` | Lambda JSONL under `stream/lab-events/` (includes 2026-08-25 object) |
| `consume.json` | Warehouse consume (run 3: skipped duplicate business keys) |
| `s3_object_ingest.txt` | Idempotent keys in `ops.s3_object_ingest` |
| `kinesis_describe.json` | Stream `specimenflow-lab-events` |
| `lambda_logs.txt` | `/aws/lambda/specimenflow-kinesis-to-s3` |
| `cloudwatch_labevents.json` | `LabEventsAccepted` = 50 on 2026-08-25 11:36 +10 |
| `ecr_push.txt` | `specimenflow-pipeline:live` digest |
| `terraform_iam_apply.txt` | Prior apply with `enable_rds=false`; `pipeline_role_arn` in outputs |
| `warehouse_stream_count.txt` | `raw.stream_lab_events` count after consume (107727) |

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
