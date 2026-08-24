# AWS evidence

Captured 2026-08-24 during `terraform apply` with profile `default` in **ap-southeast-2**.

A later `aws s3 cp` / Kinesis `PutRecords` failed because the AWS IAM Identity Center / `aws login` grant expired (`CreateOAuth2Token` / `INVALID_REQUEST`). A subsequent `aws login --profile default` opened the console authorize URL but the pending authorization expired before the browser callback completed (session cannot complete an interactive AWS console login). Re-run `aws login` in a terminal you can use, then:

```bash
export S3_BUCKET=specimenflow-raw-016365604217 AWS_REGION=ap-southeast-2
export REPLAY_MODE=kinesis REPLAY_LIMIT=50
specimenflow land --source demo
specimenflow replay
# wait for Lambda
aws s3 ls s3://$S3_BUCKET/stream/lab-events/ --recursive
specimenflow consume
```

Terraform now also defines `specimenflow-pipeline` IAM role (least privilege for land/put/get) and denies non-TLS S3 access. Apply after `aws login` to attach those resources.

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
