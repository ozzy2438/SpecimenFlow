# AWS evidence

Captured 2026-08-24 during `terraform apply` with profile `default` in **ap-southeast-2**.

A later `aws s3 cp` / Kinesis `PutRecords` failed because the `aws login` grant expired (`CreateOAuth2Token` / `INVALID_REQUEST`). Login stops on the AWS **session picker** until you click the existing console session for account `016365604217`. Prefer same-device (local `127.0.0.1` callback):

```bash
bash scripts/aws_login.sh
aws sts get-caller-identity --profile default --region ap-southeast-2
bash scripts/aws_live_path.sh
```

`--remote` is only needed off this Mac. Paste the full displayed blob (`Y29kZT1…`); do not decode it.

That script lands MIMIC-IV Demo gzip to `s3://$S3_BUCKET/raw/`, replays 50 events onto Kinesis, waits for Lambda JSONL under `stream/lab-events/`, consumes into the warehouse, and records Kinesis / CloudWatch / Lambda log evidence. Terraform also defines the `specimenflow-pipeline` IAM role (least privilege) and a TLS-only bucket policy; the script applies those when `APPLY_TERRAFORM=1`.

## Resources (from terraform output)

| Resource | Value |
| --- | --- |
| Account | 016365604217 |
| Region | ap-southeast-2 |
| S3 bucket | specimenflow-raw-016365604217 |
| Kinesis | specimenflow-lab-events (`arn:aws:kinesis:ap-southeast-2:016365604217:stream/specimenflow-lab-events`) |
| Lambda | specimenflow-kinesis-to-s3 |
| Secret | arn:aws:secretsmanager:ap-southeast-2:016365604217:secret:specimenflow/warehouse-8ULDmQ |
| ECR | 016365604217.dkr.ecr.ap-southeast-2.amazonaws.com/specimenflow-pipeline |
| RDS | not created (`enable_rds=false`; local Docker Postgres is the warehouse) |

Raw apply log: `terraform_apply.txt`. JSON: `terraform_outputs.json`.
