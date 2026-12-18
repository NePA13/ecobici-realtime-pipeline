variable "project" {
  description = "Prefix for every resource name"
  type        = string
  default     = "ecobici-pipeline"
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "gbfs_base_url" {
  description = "Base URL of the Ecobici GBFS feed"
  type        = string
  default     = "https://gbfs.mex.lyftbikes.com/gbfs/en"
}

variable "alert_email" {
  description = "Email for empty-station alerts, alarms and the budget (empty = no email)"
  type        = string
  default     = ""
}

variable "empty_alert_minutes" {
  description = "Minutes a station must stay empty before alerting"
  type        = number
  default     = 30
}

variable "history_ttl_days" {
  description = "Days of history kept in DynamoDB"
  type        = number
  default     = 7
}

variable "monthly_budget_usd" {
  type    = number
  default = 20
}

variable "pipeline_enabled" {
  description = "false pauses the schedules (no polling) without destroying anything"
  type        = bool
  default     = true
}
