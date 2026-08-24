output "raw_bucket" {
  value = aws_s3_bucket.raw.bucket
}

output "kinesis_stream" {
  value = aws_kinesis_stream.lab_events.name
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.lab_events.arn
}

output "lambda_function" {
  value = aws_lambda_function.kinesis_to_s3.function_name
}

output "secret_arn" {
  value = aws_secretsmanager_secret.warehouse.arn
}

output "ecr_repository" {
  value = aws_ecr_repository.pipeline.repository_url
}

output "rds_endpoint" {
  value       = var.enable_rds ? aws_db_instance.warehouse[0].address : null
  description = "Set enable_rds=false to skip RDS and use Docker Postgres."
}

output "aws_region" {
  value = var.aws_region
}

output "account_id" {
  value = local.account_id
}

output "pipeline_role_arn" {
  value = aws_iam_role.pipeline.arn
}
