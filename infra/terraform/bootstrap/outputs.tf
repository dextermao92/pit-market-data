output "state_bucket_name" {
  description = "Put this in live/backend.hcl as bucket, and in live/terraform.tfvars as state_bucket_name."
  value       = aws_s3_bucket.state.bucket
}

output "region" {
  description = "Region of the state bucket."
  value       = var.region
}
