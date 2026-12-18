# One zip with all the code (src/); each Lambda points to its own handler.
data "archive_file" "code" {
  type        = "zip"
  source_dir  = "${path.module}/../src"
  output_path = "${path.module}/build/code.zip"
  excludes    = ["**/__pycache__/**"]
}

locals {
  common_env = {
    METRICS_NAMESPACE = "EcobiciPipeline"
    GBFS_BASE         = var.gbfs_base_url
  }

  functions = {
    producer = {
      handler = "producer.handler.handler"
      timeout = 50
      memory  = 256
      env = {
        STREAM_NAME     = aws_kinesis_stream.stations.name
        SNAPSHOT_BUCKET = aws_s3_bucket.data.bucket
      }
    }
    consumer = {
      handler = "consumer.handler.handler"
      timeout = 60
      memory  = 256
      env = {
        STATE_TABLE      = aws_dynamodb_table.state.name
        HISTORY_TABLE    = aws_dynamodb_table.history.name
        HISTORY_TTL_DAYS = tostring(var.history_ttl_days)
      }
    }
    api = {
      handler = "api.handler.handler"
      timeout = 15
      memory  = 256
      env = {
        STATE_TABLE   = aws_dynamodb_table.state.name
        HISTORY_TABLE = aws_dynamodb_table.history.name
      }
    }
    alerts = {
      handler = "alerts.handler.handler"
      timeout = 30
      memory  = 128
      env = {
        STATE_TABLE         = aws_dynamodb_table.state.name
        TOPIC_ARN           = aws_sns_topic.alerts.arn
        EMPTY_ALERT_MINUTES = tostring(var.empty_alert_minutes)
      }
    }
  }
}

resource "aws_cloudwatch_log_group" "fn" {
  for_each          = local.functions
  name              = "/aws/lambda/${local.name}-${each.key}"
  retention_in_days = 14
}

resource "aws_lambda_function" "fn" {
  for_each         = local.functions
  function_name    = "${local.name}-${each.key}"
  role             = aws_iam_role.fn[each.key].arn
  runtime          = "python3.13"
  architectures    = ["arm64"] # Graviton: cheaper than x86
  handler          = each.value.handler
  timeout          = each.value.timeout
  memory_size      = each.value.memory
  filename         = data.archive_file.code.output_path
  source_code_hash = data.archive_file.code.output_base64sha256

  environment {
    variables = merge(local.common_env, each.value.env)
  }

  depends_on = [aws_cloudwatch_log_group.fn]
}

# ---------------- IAM: one role per function, least privilege ----------------

data "aws_iam_policy_document" "assume_lambda" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "fn" {
  for_each           = local.functions
  name               = "${local.name}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.assume_lambda.json
}

resource "aws_iam_role_policy_attachment" "logs" {
  for_each   = local.functions
  role       = aws_iam_role.fn[each.key].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

data "aws_iam_policy_document" "producer" {
  statement {
    actions   = ["kinesis:PutRecords", "kinesis:PutRecord"]
    resources = [aws_kinesis_stream.stations.arn]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${aws_s3_bucket.data.arn}/producer/*"]
  }
  statement {
    # Needed so a missing snapshot returns NoSuchKey instead of AccessDenied
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.data.arn]
  }
}

data "aws_iam_policy_document" "consumer" {
  statement {
    actions = [
      "kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary", "kinesis:ListShards",
    ]
    resources = [aws_kinesis_stream.stations.arn]
  }
  statement {
    # ListStreams does not support resource-level permissions
    actions   = ["kinesis:ListStreams"]
    resources = ["*"]
  }
  statement {
    actions   = ["dynamodb:UpdateItem"]
    resources = [aws_dynamodb_table.state.arn]
  }
  statement {
    actions   = ["dynamodb:BatchWriteItem", "dynamodb:PutItem"]
    resources = [aws_dynamodb_table.history.arn]
  }
  statement {
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.consumer_dlq.arn]
  }
}

data "aws_iam_policy_document" "api" {
  statement {
    actions   = ["dynamodb:Scan"]
    resources = [aws_dynamodb_table.state.arn]
  }
  statement {
    actions   = ["dynamodb:Query"]
    resources = [aws_dynamodb_table.history.arn]
  }
}

data "aws_iam_policy_document" "alerts" {
  statement {
    actions   = ["dynamodb:Scan", "dynamodb:UpdateItem"]
    resources = [aws_dynamodb_table.state.arn]
  }
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }
}

locals {
  policies = {
    producer = data.aws_iam_policy_document.producer.json
    consumer = data.aws_iam_policy_document.consumer.json
    api      = data.aws_iam_policy_document.api.json
    alerts   = data.aws_iam_policy_document.alerts.json
  }
}

resource "aws_iam_role_policy" "fn" {
  for_each = local.functions
  name     = "${local.name}-${each.key}"
  role     = aws_iam_role.fn[each.key].id
  policy   = local.policies[each.key]
}

# ---------------- Triggers ----------------

resource "aws_cloudwatch_event_rule" "producer" {
  name                = "${local.name}-producer-every-minute"
  schedule_expression = "rate(1 minute)"
  state               = var.pipeline_enabled ? "ENABLED" : "DISABLED"
}

resource "aws_cloudwatch_event_target" "producer" {
  rule = aws_cloudwatch_event_rule.producer.name
  arn  = aws_lambda_function.fn["producer"].arn
}

resource "aws_lambda_permission" "producer" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.fn["producer"].function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.producer.arn
}

resource "aws_cloudwatch_event_rule" "alerts" {
  name                = "${local.name}-alerts-every-5-minutes"
  schedule_expression = "rate(5 minutes)"
  state               = var.pipeline_enabled ? "ENABLED" : "DISABLED"
}

resource "aws_cloudwatch_event_target" "alerts" {
  rule = aws_cloudwatch_event_rule.alerts.name
  arn  = aws_lambda_function.fn["alerts"].arn
}

resource "aws_lambda_permission" "alerts" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.fn["alerts"].function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.alerts.arn
}

resource "aws_lambda_event_source_mapping" "consumer" {
  event_source_arn                   = aws_kinesis_stream.stations.arn
  function_name                      = aws_lambda_function.fn["consumer"].arn
  starting_position                  = "LATEST"
  batch_size                         = 200
  maximum_batching_window_in_seconds = 5
  function_response_types            = ["ReportBatchItemFailures"]
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 3
  maximum_record_age_in_seconds      = 3600

  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.consumer_dlq.arn
    }
  }

  depends_on = [aws_iam_role_policy.fn]
}
