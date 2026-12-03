# --- Writer: the collector host --------------------------------------------------------------------------------
#
# The host is not in AWS, so it cannot use an instance role: it signs with an access key of this user. The key is
# NOT a Terraform resource. aws_iam_access_key would write the secret into the state file in plain text, so the
# key is created and rotated with the CLI (see ../README.md) and lives only in the host's .env.
#
# Permissions are attached to a group, not to the user, so rotating to a new user never touches the policy.

# MFA cannot apply here: the only member is a machine user that signs API calls with an access key and has no
# console password. The person who restores goes through the restore role, which does require MFA.
#trivy:ignore:AVD-AWS-0123
resource "aws_iam_group" "backup_writers" {
  name = "${var.project}-backup-writers"
  path = "/${var.project}/"
}

resource "aws_iam_user" "backup_writer" {
  name = "${var.project}-backup-writer"
  path = "/${var.project}/"
}

resource "aws_iam_user_group_membership" "backup_writer" {
  user   = aws_iam_user.backup_writer.name
  groups = [aws_iam_group.backup_writers.name]
}

resource "aws_iam_policy" "backup_writer" {
  name        = "${var.project}-backup-writer"
  path        = "/${var.project}/"
  description = "Append raw files to the backup bucket and publish ${var.metric_namespace} metrics. No deletes."

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "AppendRawObjects"
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = [local.raw_objects_arn]
      },
      {
        # HeadObject (checksum check after upload) needs s3:GetObject.
        Sid      = "VerifyRawObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = [local.raw_objects_arn]
      },
      {
        Sid      = "ListRawPrefixOnly"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = [local.backup_bucket_arn]
        Condition = {
          StringLike = { "s3:prefix" = [var.raw_prefix, "${var.raw_prefix}*"] }
        }
      },
      {
        # PutMetricData has no resource-level permissions; the namespace condition is how it is scoped.
        Sid      = "PublishCollectorMetrics"
        Effect   = "Allow"
        Action   = ["cloudwatch:PutMetricData"]
        Resource = ["*"]
        Condition = {
          StringEquals = { "cloudwatch:namespace" = var.metric_namespace }
        }
      },
      {
        Sid      = "DenyDestructiveBucketActions"
        Effect   = "Deny"
        Action   = local.destructive_s3_actions
        Resource = [local.backup_bucket_arn, "${local.backup_bucket_arn}/*"]
      },
    ]
  })
}

resource "aws_iam_group_policy_attachment" "backup_writer" {
  group      = aws_iam_group.backup_writers.name
  policy_arn = aws_iam_policy.backup_writer.arn
}

# --- Restore: a person, with MFA -------------------------------------------------------------------------------

resource "aws_iam_role" "restore" {
  name                 = "${var.project}-restore"
  path                 = "/${var.project}/"
  description          = "Read and thaw raw backups for a restore or a restore drill. Requires MFA."
  max_session_duration = 3600

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AssumeWithMfa"
        Effect    = "Allow"
        Principal = { AWS = local.restore_principals }
        Action    = "sts:AssumeRole"
        Condition = { Bool = { "aws:MultiFactorAuthPresent" = "true" } }
      },
    ]
  })
}

resource "aws_iam_role_policy" "restore" {
  name = "read-and-thaw-raw"
  role = aws_iam_role.restore.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        # RestoreObject brings a Deep Archive object back for download (12-48 h with the Bulk tier).
        Sid      = "ReadAndThawRawObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion", "s3:RestoreObject"]
        Resource = [local.raw_objects_arn]
      },
      {
        Sid      = "ListBackup"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:ListBucketVersions"]
        Resource = [local.backup_bucket_arn]
      },
    ]
  })
}
