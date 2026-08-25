resource "aws_kinesis_stream" "lab_events" {
  name             = "${var.project_name}-lab-events"
  shard_count      = 1
  retention_period = 24
  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis"
  tags = {
    Project = var.project_name
  }
}

data "archive_file" "kinesis_lambda" {
  type        = "zip"
  source_dir  = "${path.module}/../lambda/kinesis_to_s3"
  output_path = "${path.module}/../lambda/kinesis_to_s3.zip"
}

resource "aws_iam_role" "lambda_kinesis" {
  name = "${var.project_name}-kinesis-lambda"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "lambda_kinesis" {
  name = "${var.project_name}-kinesis-lambda"
  role = aws_iam_role.lambda_kinesis.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "KinesisRead"
        Effect   = "Allow"
        Action   = ["kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:ListShards", "kinesis:ListStreams"]
        Resource = aws_kinesis_stream.lab_events.arn
      },
      {
        Sid    = "S3Write"
        Effect = "Allow"
        Action = ["s3:PutObject", "s3:AbortMultipartUpload"]
        Resource = [
          "${aws_s3_bucket.raw.arn}/stream/*",
          "${aws_s3_bucket.raw.arn}/quarantine/*",
        ]
      },
      {
        Sid      = "KmsDecryptKinesis"
        Effect   = "Allow"
        Action   = ["kms:Decrypt"]
        Resource = "*"
        Condition = {
          StringEquals = {
            "kms:ViaService" = "kinesis.${var.aws_region}.amazonaws.com"
          }
        }
      },
      {
        Sid      = "Metrics"
        Effect   = "Allow"
        Action   = ["cloudwatch:PutMetricData"]
        Resource = "*"
        Condition = {
          StringEquals = {
            "cloudwatch:namespace" = "SpecimenFlow"
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda_kinesis.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${var.project_name}-kinesis-to-s3"
  retention_in_days = 14
}

resource "aws_lambda_function" "kinesis_to_s3" {
  function_name    = "${var.project_name}-kinesis-to-s3"
  filename         = data.archive_file.kinesis_lambda.output_path
  source_code_hash = data.archive_file.kinesis_lambda.output_base64sha256
  handler          = "handler.handler"
  runtime          = "python3.12"
  role             = aws_iam_role.lambda_kinesis.arn
  timeout          = 60
  memory_size      = 256
  environment {
    variables = {
      S3_BUCKET         = aws_s3_bucket.raw.bucket
      S3_PREFIX         = "stream/lab-events/"
      QUARANTINE_PREFIX = "quarantine/lab-events/"
    }
  }
  depends_on = [aws_cloudwatch_log_group.lambda]
}

resource "aws_lambda_event_source_mapping" "kinesis" {
  event_source_arn                   = aws_kinesis_stream.lab_events.arn
  function_name                      = aws_lambda_function.kinesis_to_s3.arn
  starting_position                  = "TRIM_HORIZON"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 2
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 3
  enabled                            = true
}

resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${var.project_name}-kinesis-lambda-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Kinesis-to-S3 Lambda errors"
  dimensions = {
    FunctionName = aws_lambda_function.kinesis_to_s3.function_name
  }
}

resource "aws_cloudwatch_metric_alarm" "lab_events_rejected" {
  alarm_name          = "${var.project_name}-lab-events-rejected"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "LabEventsRejected"
  namespace           = "SpecimenFlow"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_description   = "Malformed lab events quarantined by the Kinesis Lambda"
}

resource "aws_cloudwatch_metric_alarm" "kinesis_iterator_age" {
  alarm_name          = "${var.project_name}-kinesis-iterator-age"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Maximum"
  threshold           = 60000
  dimensions = {
    StreamName = aws_kinesis_stream.lab_events.name
  }
}

resource "aws_cloudwatch_dashboard" "ops" {
  dashboard_name = "${var.project_name}-ops"
  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          title  = "Lab events accepted vs rejected"
          region = var.aws_region
          metrics = [
            ["SpecimenFlow", "LabEventsAccepted"],
            [".", "LabEventsRejected"],
          ]
          stat   = "Sum"
          period = 60
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          title  = "Lambda errors"
          region = var.aws_region
          metrics = [
            ["AWS/Lambda", "Errors", "FunctionName", aws_lambda_function.kinesis_to_s3.function_name],
          ]
        }
      }
    ]
  })
}
