output "backup_bucket_name" {
  description = "Bucket the raw/ tree is mirrored into."
  value       = aws_s3_bucket.backup.bucket
}

output "backup_writer_user" {
  description = "IAM user whose access key the collector host uses. Create the key with the CLI, not Terraform."
  value       = aws_iam_user.backup_writer.name
}

output "restore_role_arn" {
  description = "Role to assume (with MFA) for a restore or a restore drill."
  value       = aws_iam_role.restore.arn
}

output "ci_plan_role_arn" {
  description = "Role GitHub Actions assumes for terraform plan; set it as the AWS_PLAN_ROLE_ARN repository variable."
  value       = try(aws_iam_role.ci_plan[0].arn, null)
}

output "alerts_topic_arn" {
  description = "SNS topic every alarm notifies."
  value       = aws_sns_topic.alerts.arn
}

output "alarm_names" {
  description = "CloudWatch alarms in this stack."
  value = [
    aws_cloudwatch_metric_alarm.host_heartbeat.alarm_name,
    aws_cloudwatch_metric_alarm.backup_freshness.alarm_name,
  ]
}

output "metric_namespace" {
  description = "Namespace the host publishes HostHeartbeat and BackupSuccess to."
  value       = var.metric_namespace
}
