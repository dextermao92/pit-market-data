data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  partition  = data.aws_partition.current.partition

  # Names and ARNs are built here rather than read back from resources, so every policy document is known at plan
  # time and the tests in tests/ can assert on it without AWS.
  backup_bucket_name = "${var.project}-raw-backup-${local.account_id}"
  backup_bucket_arn  = "arn:${local.partition}:s3:::${local.backup_bucket_name}"
  raw_objects_arn    = "${local.backup_bucket_arn}/${var.raw_prefix}*"
  state_bucket_arn   = "arn:${local.partition}:s3:::${var.state_bucket_name}"

  restore_principals = length(var.restore_principal_arns) > 0 ? var.restore_principal_arns : [
    "arn:${local.partition}:iam::${local.account_id}:root",
  ]

  # Bucket actions no principal of this stack is ever granted. The writer gets them as an explicit deny, so a
  # policy attached later by mistake cannot add them back.
  destructive_s3_actions = [
    "s3:DeleteObject",
    "s3:DeleteObjectVersion",
    "s3:BypassGovernanceRetention",
    "s3:PutObjectRetention",
    "s3:PutObjectLegalHold",
    "s3:PutBucketObjectLockConfiguration",
    "s3:PutLifecycleConfiguration",
    "s3:PutBucketVersioning",
    "s3:PutBucketPolicy",
    "s3:DeleteBucketPolicy",
    "s3:DeleteBucket",
  ]
}
