terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Partial configuration: bucket, key and region come from backend.hcl (see backend.hcl.example), so the account
  # ID in the bucket name stays out of git. use_lockfile = true locks with an S3 object, no DynamoDB table.
  backend "s3" {}
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project   = var.project
      Stack     = "live"
      ManagedBy = "terraform"
      Repo      = var.github_repository
    }
  }
}
