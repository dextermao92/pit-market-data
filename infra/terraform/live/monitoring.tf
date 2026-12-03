# Off-host monitoring. Every existing check (watchdog, host_watch, Discord alerts) runs on the collector host, so
# a host that loses power or network goes silent instead of raising an alert. These alarms run in AWS and treat a
# missing datapoint as a failure: the host has to keep proving it is alive.

# Not encrypted with KMS: CloudWatch cannot publish to a topic encrypted with the AWS-managed aws/sns key, and a
# customer-managed key (1 USD/month) would protect alarm names and nothing else.
#trivy:ignore:AVD-AWS-0095
resource "aws_sns_topic" "alerts" {
  name = "${var.project}-alerts"
}

# Each address receives a confirmation email; the subscription stays pending until the link in it is clicked.
resource "aws_sns_topic_subscription" "email" {
  for_each = toset(var.alert_emails)

  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

# Dead man's switch for the host: host_watch sends HostHeartbeat = 1 every heartbeat_period_seconds.
resource "aws_cloudwatch_metric_alarm" "host_heartbeat" {
  alarm_name        = "${var.project}-host-heartbeat-missing"
  alarm_description = "No HostHeartbeat from ${var.host_name} for ${var.heartbeat_missed_periods * var.heartbeat_period_seconds / 60} minutes: the collector host, its network or host_watch is down."

  namespace   = var.metric_namespace
  metric_name = "HostHeartbeat"
  dimensions  = { Host = var.host_name }
  statistic   = "SampleCount"
  period      = var.heartbeat_period_seconds

  comparison_operator = "LessThanThreshold"
  threshold           = 1
  evaluation_periods  = var.heartbeat_missed_periods
  datapoints_to_alarm = var.heartbeat_missed_periods
  treat_missing_data  = "breaching"

  actions_enabled = var.alarm_actions_enabled
  alarm_actions   = [aws_sns_topic.alerts.arn]
  ok_actions      = [aws_sns_topic.alerts.arn]
}

# The backup job sends BackupSuccess = 1 at the end of every successful run, including runs with nothing new.
resource "aws_cloudwatch_metric_alarm" "backup_freshness" {
  alarm_name        = "${var.project}-backup-stale"
  alarm_description = "No successful raw backup for ${var.backup_max_silence_hours} hours."

  namespace   = var.metric_namespace
  metric_name = "BackupSuccess"
  statistic   = "Sum"
  period      = 3600

  comparison_operator = "LessThanThreshold"
  threshold           = 1
  evaluation_periods  = var.backup_max_silence_hours
  datapoints_to_alarm = var.backup_max_silence_hours
  treat_missing_data  = "breaching"

  actions_enabled = var.alarm_actions_enabled
  alarm_actions   = [aws_sns_topic.alerts.arn]
  ok_actions      = [aws_sns_topic.alerts.arn]
}
