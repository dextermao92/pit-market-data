variable "region" {
  description = "AWS region for every resource in this stack."
  type        = string
  default     = "ap-southeast-2"

  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]$", var.region))
    error_message = "region must look like an AWS region, such as ap-southeast-2."
  }
}

variable "project" {
  description = "Short project name, used as a prefix for every resource name."
  type        = string
  default     = "pit"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,20}$", var.project))
    error_message = "project must be 2-21 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "state_bucket_name" {
  description = "Name of the Terraform state bucket made by the bootstrap stack. The CI plan role may read it."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.state_bucket_name))
    error_message = "state_bucket_name must be a valid S3 bucket name (the bootstrap stack's state_bucket_name output)."
  }
}

# --- Backup bucket -------------------------------------------------------------------------------------------

variable "raw_prefix" {
  description = "Key prefix the collector's raw/ tree is mirrored under. The writer may only touch keys below it."
  type        = string
  default     = "raw/"

  validation {
    condition     = can(regex("^[a-z0-9_-]+/$", var.raw_prefix))
    error_message = "raw_prefix must be one path segment ending in a slash, such as raw/."
  }
}

variable "object_lock_days" {
  description = "Default Object Lock retention (governance mode) for every object version written to the bucket."
  type        = number
  default     = 365

  validation {
    condition     = var.object_lock_days >= 1 && var.object_lock_days <= 3650 && floor(var.object_lock_days) == var.object_lock_days
    error_message = "object_lock_days must be a whole number of days between 1 and 3650."
  }
}

variable "deep_archive_after_days" {
  description = "Days after upload before raw objects move to S3 Glacier Deep Archive."
  type        = number
  default     = 30

  validation {
    condition     = var.deep_archive_after_days >= 0 && floor(var.deep_archive_after_days) == var.deep_archive_after_days
    error_message = "deep_archive_after_days must be a whole number of days, 0 or more."
  }
}

# --- Monitoring ----------------------------------------------------------------------------------------------

variable "metric_namespace" {
  description = "CloudWatch namespace for the collector's custom metrics. The writer may only publish to this one."
  type        = string
  default     = "PIT"
}

variable "host_name" {
  description = "Value of the Host dimension on the HostHeartbeat metric."
  type        = string
  default     = "collector"
}

variable "heartbeat_period_seconds" {
  description = "How often the host sends HostHeartbeat; also the alarm period."
  type        = number
  default     = 300

  validation {
    condition     = var.heartbeat_period_seconds >= 60 && var.heartbeat_period_seconds % 60 == 0
    error_message = "heartbeat_period_seconds must be a multiple of 60, at least 60."
  }
}

variable "heartbeat_missed_periods" {
  description = "Consecutive periods without a heartbeat before the host alarm fires."
  type        = number
  default     = 3

  validation {
    condition     = var.heartbeat_missed_periods >= 1 && var.heartbeat_missed_periods * var.heartbeat_period_seconds <= 86400
    error_message = "heartbeat_missed_periods must be at least 1, and periods x period may not exceed one day (a CloudWatch limit)."
  }
}

variable "backup_max_silence_hours" {
  description = "Hours without a BackupSuccess datapoint before the backup-freshness alarm fires."
  type        = number
  default     = 36

  validation {
    condition     = var.backup_max_silence_hours >= 1 && var.backup_max_silence_hours <= 168 && floor(var.backup_max_silence_hours) == var.backup_max_silence_hours
    error_message = "backup_max_silence_hours must be a whole number from 1 to 168 (CloudWatch evaluates at most 7 days)."
  }
}

variable "alarm_actions_enabled" {
  description = "Whether alarms notify. Off until the host actually sends its metrics, or every alarm starts in ALARM."
  type        = bool
  default     = false
}

variable "alert_emails" {
  description = "Addresses subscribed to the alert topic and to budget notifications. Keep them in terraform.tfvars, not in git."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for e in var.alert_emails : can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", e))])
    error_message = "Every entry in alert_emails must be an email address."
  }
}

variable "monthly_budget_usd" {
  description = "Monthly cost budget for the account, in USD. Expected spend is about 1 USD."
  type        = number
  default     = 5

  validation {
    condition     = var.monthly_budget_usd > 0
    error_message = "monthly_budget_usd must be positive."
  }
}

# --- Access --------------------------------------------------------------------------------------------------

variable "restore_principal_arns" {
  description = "Principals allowed to assume the restore role (with MFA). Empty means the account root, which delegates to IAM."
  type        = list(string)
  default     = []
}

variable "github_repository" {
  description = "owner/name of the GitHub repository whose Actions may assume the read-only plan role. Empty disables the role."
  type        = string
  default     = "dextermao92/pit-market-data"

  validation {
    condition     = var.github_repository == "" || can(regex("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", var.github_repository))
    error_message = "github_repository must be owner/name, or empty."
  }
}

variable "github_oidc_provider_arn" {
  description = "ARN of an existing GitHub Actions OIDC provider in the account. Empty creates one (an account holds one per URL)."
  type        = string
  default     = ""
}
