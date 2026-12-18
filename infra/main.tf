terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }

  # Remote state in S3 with native locking (no DynamoDB lock table needed).
  # bucket/key/region are passed with -backend-config (see backend.hcl.example).
  backend "s3" {
    use_lockfile = true
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project   = var.project
      ManagedBy = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  name    = var.project
  account = data.aws_caller_identity.current.account_id
}

# ---------------- Storage ----------------

# Private bucket: the producer keeps its last snapshot here to detect changes
resource "aws_s3_bucket" "data" {
  bucket        = "${local.name}-data-${local.account}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ---------------- Streaming ----------------

resource "aws_kinesis_stream" "stations" {
  name             = "${local.name}-stations"
  retention_period = 24

  # PROVISIONED with 1 shard is the cheapest option for this volume
  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
  shard_count = 1
}

# Records the consumer could not process after all retries end up here
resource "aws_sqs_queue" "consumer_dlq" {
  name                      = "${local.name}-consumer-dlq"
  message_retention_seconds = 1209600 # 14 days
}

# ---------------- Database ----------------

resource "aws_dynamodb_table" "state" {
  name         = "${local.name}-station-state"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "station_id"

  attribute {
    name = "station_id"
    type = "S"
  }
}

resource "aws_dynamodb_table" "history" {
  name         = "${local.name}-station-history"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "station_id"
  range_key    = "ts"

  attribute {
    name = "station_id"
    type = "S"
  }

  attribute {
    name = "ts"
    type = "N"
  }

  # DynamoDB deletes old rows for free when expires_at passes
  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }
}

# ---------------- Alerts ----------------

resource "aws_sns_topic" "alerts" {
  name = "${local.name}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}
