# GitHub Actions runs `terraform plan` against the real account through OIDC: a short-lived token per job, no
# long-lived AWS key stored in GitHub. The role can read this stack's resources and its state, and change nothing;
# apply stays a deliberate local step.

locals {
  github_ci_enabled  = var.github_repository != ""
  create_oidc        = local.github_ci_enabled && var.github_oidc_provider_arn == ""
  github_oidc_domain = "token.actions.githubusercontent.com"

  # A provider's ARN is fixed by its URL, so it is spelled out rather than read from the resource: the trust
  # policy is then known at plan time (and testable offline). depends_on on the role keeps the creation order.
  github_oidc_arn = local.create_oidc ? "arn:${local.partition}:iam::${local.account_id}:oidc-provider/${local.github_oidc_domain}" : var.github_oidc_provider_arn

  # Only pull requests in this repository and pushes to main. Forks, other branches, tags and environments get
  # tokens with other subjects and are refused.
  github_plan_subjects = [
    "repo:${var.github_repository}:pull_request",
    "repo:${var.github_repository}:ref:refs/heads/main",
  ]
}

resource "aws_iam_openid_connect_provider" "github" {
  count = local.create_oidc ? 1 : 0

  url            = "https://${local.github_oidc_domain}"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "ci_plan" {
  count = local.github_ci_enabled ? 1 : 0

  name                 = "${var.project}-ci-plan"
  path                 = "/${var.project}/"
  description          = "Read-only role for terraform plan in GitHub Actions (${var.github_repository})."
  max_session_duration = 3600

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "GitHubActionsOidc"
        Effect    = "Allow"
        Principal = { Federated = local.github_oidc_arn }
        Action    = "sts:AssumeRoleWithWebIdentity"
        Condition = {
          StringEquals = {
            "${local.github_oidc_domain}:aud" = "sts.amazonaws.com"
            "${local.github_oidc_domain}:sub" = local.github_plan_subjects
          }
        }
      },
    ]
  })

  depends_on = [aws_iam_openid_connect_provider.github]
}

# The wildcards below are read-only action families (Get*, List*) scoped to this account or to this stack's two
# buckets: a refresh reads a dozen bucket and IAM attributes, and listing each API call would rot with the provider.
resource "aws_iam_role_policy" "ci_plan" {
  count = local.github_ci_enabled ? 1 : 0

  name = "plan-read-only"
  role = aws_iam_role.ci_plan[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadState"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = ["${local.state_bucket_arn}/*"]
      },
      {
        # Bucket-level ARNs only: this reads bucket configuration, never the backed-up objects.
        Sid    = "ReadBucketConfiguration"
        Effect = "Allow"
        Action = [
          "s3:ListBucket",
          "s3:GetBucket*",
          "s3:GetAccelerateConfiguration",
          "s3:GetEncryptionConfiguration",
          "s3:GetLifecycleConfiguration",
          "s3:GetReplicationConfiguration",
        ]
        Resource = [local.state_bucket_arn, local.backup_bucket_arn]
      },
      {
        Sid      = "ReadIam"
        Effect   = "Allow"
        Action   = ["iam:Get*", "iam:List*"]
        Resource = ["arn:${local.partition}:iam::${local.account_id}:*"]
      },
      {
        Sid    = "ReadMonitoring"
        Effect = "Allow"
        Action = [
          "cloudwatch:DescribeAlarms",
          "cloudwatch:ListTagsForResource",
          "sns:GetTopicAttributes",
          "sns:GetSubscriptionAttributes",
          "sns:ListSubscriptionsByTopic",
          "sns:ListTagsForResource",
          "budgets:ViewBudget",
          "budgets:ListTagsForResource",
        ]
        Resource = ["*"]
      },
    ]
  })
}
