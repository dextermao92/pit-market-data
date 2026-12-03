# Offline tests: the AWS provider is mocked, so `terraform test` needs no credentials and creates nothing.
# They pin the properties the design depends on, so a later edit that weakens one fails CI.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }

  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
}

variables {
  state_bucket_name = "pit-tfstate-123456789012"
}

run "backup_bucket_is_private_locked_and_archived" {
  command = plan

  assert {
    condition     = aws_s3_bucket.backup.bucket == "pit-raw-backup-123456789012" && aws_s3_bucket.backup.object_lock_enabled
    error_message = "The backup bucket must be named after the account and created with Object Lock."
  }

  assert {
    condition     = aws_s3_bucket_versioning.backup.versioning_configuration[0].status == "Enabled"
    error_message = "Versioning must be on: Object Lock requires it, and it keeps every write."
  }

  assert {
    condition = (
      aws_s3_bucket_object_lock_configuration.backup.rule[0].default_retention[0].mode == "GOVERNANCE" &&
      aws_s3_bucket_object_lock_configuration.backup.rule[0].default_retention[0].days == 365
    )
    error_message = "Default retention must be 365 days in governance mode."
  }

  assert {
    condition = alltrue([
      aws_s3_bucket_public_access_block.backup.block_public_acls,
      aws_s3_bucket_public_access_block.backup.block_public_policy,
      aws_s3_bucket_public_access_block.backup.ignore_public_acls,
      aws_s3_bucket_public_access_block.backup.restrict_public_buckets,
    ])
    error_message = "All four public access blocks must be on."
  }

  assert {
    condition = anytrue([
      for r in aws_s3_bucket_lifecycle_configuration.backup.rule :
      r.id == "raw-to-deep-archive" && r.filter[0].prefix == "raw/" &&
      alltrue([for t in r.transition : t.storage_class == "DEEP_ARCHIVE" && t.days == 30])
    ])
    error_message = "raw/ must move to Deep Archive after 30 days."
  }

  assert {
    condition = anytrue([
      for s in jsondecode(aws_s3_bucket_policy.backup.policy).Statement :
      s.Effect == "Deny" && s.Condition.Bool["aws:SecureTransport"] == "false"
    ])
    error_message = "The bucket policy must refuse requests without TLS."
  }
}

run "writer_can_append_but_never_delete" {
  command = plan

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_policy.backup_writer.policy).Statement :
      s.Effect == "Deny" || length([
        for a in flatten([s.Action]) : a
        if strcontains(a, "*") || startswith(a, "s3:Delete") || a == "s3:BypassGovernanceRetention"
      ]) == 0
    ])
    error_message = "No Allow statement of the writer may grant wildcards, deletes or a governance bypass."
  }

  assert {
    condition = alltrue([
      for a in ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:BypassGovernanceRetention", "s3:PutObjectRetention", "s3:PutLifecycleConfiguration"] :
      contains(flatten([for s in jsondecode(aws_iam_policy.backup_writer.policy).Statement : s.Action if s.Effect == "Deny"]), a)
    ])
    error_message = "The writer must carry an explicit deny on deletes, retention changes and the governance bypass."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_policy.backup_writer.policy).Statement :
      alltrue([for r in s.Resource : r == "arn:aws:s3:::pit-raw-backup-123456789012/raw/*"])
      if contains(flatten([s.Action]), "s3:PutObject")
    ])
    error_message = "PutObject must be limited to keys under raw/."
  }

  assert {
    condition = one([
      for s in jsondecode(aws_iam_policy.backup_writer.policy).Statement :
      s.Condition.StringEquals["cloudwatch:namespace"] if contains(flatten([s.Action]), "cloudwatch:PutMetricData")
    ]) == "PIT"
    error_message = "The writer may only publish metrics to the PIT namespace."
  }

  assert {
    condition     = aws_iam_group_policy_attachment.backup_writer.group == aws_iam_group.backup_writers.name
    error_message = "The writer policy must be attached to the group, not to the user."
  }
}

run "restore_role_requires_mfa" {
  command = plan

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role.restore.assume_role_policy).Statement :
      s.Condition.Bool["aws:MultiFactorAuthPresent"] == "true"
    ])
    error_message = "Assuming the restore role must require MFA."
  }

  assert {
    condition     = jsondecode(aws_iam_role.restore.assume_role_policy).Statement[0].Principal.AWS == ["arn:aws:iam::123456789012:root"]
    error_message = "With no restore_principal_arns the role must trust only this account."
  }

  assert {
    condition = length([
      for s in jsondecode(aws_iam_role_policy.restore.policy).Statement : s
      if anytrue([for a in s.Action : startswith(a, "s3:Delete") || startswith(a, "s3:Put")])
    ]) == 0
    error_message = "The restore role must not be able to write or delete."
  }
}

run "ci_role_trusts_only_this_repository" {
  command = plan

  assert {
    condition     = length(aws_iam_openid_connect_provider.github) == 1
    error_message = "With no existing provider ARN the stack must create the GitHub OIDC provider."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role.ci_plan[0].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] ==
      ["repo:dextermao92/pit-market-data:pull_request", "repo:dextermao92/pit-market-data:ref:refs/heads/main"]
    )
    error_message = "The plan role must trust only this repository's pull requests and main."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.ci_plan[0].policy).Statement :
      alltrue([
        for a in s.Action :
        can(regex("^[a-z0-9]+:(Get|List|Describe|View)", a))
      ])
    ])
    error_message = "The plan role may only hold Get, List, Describe and View actions."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.ci_plan[0].policy).Statement :
      !contains(s.Resource, "arn:aws:s3:::pit-raw-backup-123456789012/*")
    ])
    error_message = "The plan role must not be able to read backed-up objects."
  }
}

run "existing_oidc_provider_is_reused" {
  command = plan

  variables {
    github_oidc_provider_arn = "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
  }

  assert {
    condition     = length(aws_iam_openid_connect_provider.github) == 0
    error_message = "An existing provider must be reused, not duplicated."
  }

  assert {
    condition     = jsondecode(aws_iam_role.ci_plan[0].assume_role_policy).Statement[0].Principal.Federated == var.github_oidc_provider_arn
    error_message = "The plan role must trust the existing provider."
  }
}

run "ci_role_can_be_disabled" {
  command = plan

  variables {
    github_repository = ""
  }

  assert {
    condition     = length(aws_iam_role.ci_plan) == 0 && length(aws_iam_openid_connect_provider.github) == 0
    error_message = "An empty github_repository must create no CI role and no OIDC provider."
  }
}

run "alarms_treat_silence_as_failure_and_start_muted" {
  command = plan

  assert {
    condition = alltrue([
      for a in [aws_cloudwatch_metric_alarm.host_heartbeat, aws_cloudwatch_metric_alarm.backup_freshness] :
      a.treat_missing_data == "breaching" && a.namespace == "PIT" && !a.actions_enabled
    ])
    error_message = "Both alarms must treat missing data as breaching and stay muted by default."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.host_heartbeat.period * aws_cloudwatch_metric_alarm.host_heartbeat.evaluation_periods == 900
    error_message = "The host alarm must fire after 15 minutes without a heartbeat."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.backup_freshness.period * aws_cloudwatch_metric_alarm.backup_freshness.evaluation_periods == 36 * 3600
    error_message = "The backup alarm must fire after 36 hours without a success."
  }

  assert {
    condition     = length(aws_sns_topic_subscription.email) == 0 && length(aws_budgets_budget.monthly.notification) == 0
    error_message = "Without alert_emails there must be no subscriptions and no budget notifications."
  }
}

run "alert_emails_wire_up_notifications" {
  command = plan

  variables {
    alert_emails          = ["ops@example.com"]
    alarm_actions_enabled = true
  }

  assert {
    condition     = length(aws_sns_topic_subscription.email) == 1 && aws_sns_topic_subscription.email["ops@example.com"].protocol == "email"
    error_message = "Each alert email must get one email subscription."
  }

  assert {
    condition     = length(aws_budgets_budget.monthly.notification) == 2 && aws_budgets_budget.monthly.limit_amount == "5.00"
    error_message = "A 5.00 USD budget must notify at 80 % actual and 100 % forecast."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.host_heartbeat.actions_enabled && aws_cloudwatch_metric_alarm.backup_freshness.actions_enabled
    error_message = "alarm_actions_enabled must turn the alarm actions on."
  }
}

run "rejects_an_invalid_email" {
  command = plan

  variables {
    alert_emails = ["not-an-email"]
  }

  expect_failures = [var.alert_emails]
}

run "rejects_a_backup_window_cloudwatch_cannot_evaluate" {
  command = plan

  variables {
    backup_max_silence_hours = 200
  }

  expect_failures = [var.backup_max_silence_hours]
}
