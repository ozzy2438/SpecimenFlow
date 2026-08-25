#!/usr/bin/env bash
# Limited live AWS path: land demo gzip to S3 raw/, emit 50 events to Kinesis,
# wait for Lambda JSONL, consume into the local warehouse.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${S3_BUCKET:=specimenflow-raw-016365604217}"
: "${AWS_REGION:=ap-southeast-2}"
: "${AWS_PROFILE:=default}"
: "${KINESIS_STREAM:=specimenflow-lab-events}"
: "${REPLAY_LIMIT:=50}"
# Skip apply after a fresh clone (no local tfstate) so we do not recreate live resources.
if [[ -z "${APPLY_TERRAFORM:-}" ]]; then
  if [[ -f infra/terraform/terraform.tfstate ]]; then
    APPLY_TERRAFORM=1
  else
    APPLY_TERRAFORM=0
  fi
fi

export S3_BUCKET AWS_REGION AWS_PROFILE KINESIS_STREAM REPLAY_LIMIT APPLY_TERRAFORM
export REPLAY_MODE=kinesis
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_CREDENTIAL_EXPIRATION || true

mkdir -p evidence/aws

echo "== sts =="
aws sts get-caller-identity --profile "$AWS_PROFILE" --region "$AWS_REGION" \
  | tee evidence/aws/sts_identity.json

# Export temporary keys so Docker Terraform and boto3 (env-first) share one session.
eval "$(aws configure export-credentials --profile "$AWS_PROFILE" --format env)"
export AWS_DEFAULT_REGION="$AWS_REGION"

if [[ "$APPLY_TERRAFORM" == "1" ]]; then
  echo "== terraform apply (enable_rds=false; attaches pipeline IAM + TLS bucket policy) =="
  if ! docker run --rm \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
    -e AWS_DEFAULT_REGION="$AWS_REGION" \
    -v "$PWD/infra":/infra \
    -w /infra/terraform \
    hashicorp/terraform:1.15.9 \
    apply -input=false -auto-approve -var='enable_rds=false' \
    | tee evidence/aws/terraform_iam_apply.txt; then
    echo "terraform apply failed; continuing ingest against existing resources" \
      | tee -a evidence/aws/terraform_iam_apply.txt
  fi
fi

echo "== land =="
.venv/bin/specimenflow land --source demo | tee evidence/aws/land.json

echo "== kinesis replay (limit ${REPLAY_LIMIT}) =="
aws s3 ls "s3://${S3_BUCKET}/stream/lab-events/" --recursive \
  --region "$AWS_REGION" > evidence/aws/s3_stream_before.txt || true
.venv/bin/specimenflow replay | tee evidence/aws/replay.json

echo "== wait for new Lambda JSONL =="
found=0
for i in $(seq 1 24); do
  aws s3 ls "s3://${S3_BUCKET}/stream/lab-events/" --recursive \
    --region "$AWS_REGION" > evidence/aws/s3_stream.txt || true
  if ! diff -q evidence/aws/s3_stream_before.txt evidence/aws/s3_stream.txt >/dev/null 2>&1; then
    found=1
    break
  fi
  sleep 5
done
if [[ "$found" -ne 1 ]]; then
  echo "Lambda did not write a new stream JSONL within wait window" >&2
  exit 2
fi

aws s3 ls "s3://${S3_BUCKET}/raw/" --recursive --region "$AWS_REGION" \
  | tee evidence/aws/s3_raw.txt
cat evidence/aws/s3_stream.txt

echo "== consume =="
.venv/bin/specimenflow consume | tee evidence/aws/consume.json

echo "== warehouse ingest keys =="
PGPASSWORD="${POSTGRES_PASSWORD:-specimenflow}" psql \
  -h "${POSTGRES_HOST:-localhost}" \
  -p "${POSTGRES_PORT:-55470}" \
  -U "${POSTGRES_USER:-specimenflow}" \
  -d "${POSTGRES_DB:-warehouse}" \
  -c "SELECT s3_key, row_count, processed_at FROM ops.s3_object_ingest ORDER BY processed_at DESC LIMIT 20;" \
  | tee evidence/aws/s3_object_ingest.txt

echo "== kinesis + lambda evidence =="
aws kinesis describe-stream-summary --stream-name "$KINESIS_STREAM" --region "$AWS_REGION" \
  | tee evidence/aws/kinesis_describe.json
aws logs tail "/aws/lambda/specimenflow-kinesis-to-s3" --since 15m --region "$AWS_REGION" \
  | tee evidence/aws/lambda_logs.txt || true
aws cloudwatch get-metric-data --region "$AWS_REGION" --cli-input-json "$(cat <<JSON
{
  "StartTime": "$(date -u -v-20M +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '20 minutes ago' +%Y-%m-%dT%H:%M:%SZ)",
  "EndTime": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "MetricDataQueries": [
    {
      "Id": "accepted",
      "MetricStat": {
        "Metric": {"Namespace": "SpecimenFlow", "MetricName": "LabEventsAccepted"},
        "Period": 60,
        "Stat": "Sum"
      }
    }
  ]
}
JSON
)" | tee evidence/aws/cloudwatch_labevents.json || true

echo "== ecr push (best effort; macOS keychain may block docker login) =="
ECR_URI="016365604217.dkr.ecr.${AWS_REGION}.amazonaws.com/specimenflow-pipeline"
if docker image inspect specimenflow-pipeline:local >/dev/null 2>&1; then
  {
    aws ecr get-login-password --region "$AWS_REGION" \
      | docker login --username AWS --password-stdin "016365604217.dkr.ecr.${AWS_REGION}.amazonaws.com" \
      && docker tag specimenflow-pipeline:local "${ECR_URI}:live" \
      && docker push "${ECR_URI}:live"
  } | tee evidence/aws/ecr_push.txt || echo "ecr_push_skipped" | tee -a evidence/aws/ecr_push.txt
else
  echo "local pipeline image missing; skip ECR push" | tee evidence/aws/ecr_push.txt
fi
