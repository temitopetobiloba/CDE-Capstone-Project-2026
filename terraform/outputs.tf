output "state_bucket_name" {
  description = "Bucket holding Terraform state."
  value       = aws_s3_bucket.tfstate.bucket
}

output "raw_bucket_name" {
  description = "Raw data lake bucket the extractors write Parquet to."
  value       = aws_s3_bucket.raw.bucket
}

output "pipeline_role_arn" {
  description = "IAM role assumed by Airflow and the extractors."
  value       = aws_iam_role.pipeline.arn
}

output "ssm_prefix" {
  description = "Parameter Store path prefix for all project secrets."
  value       = local.ssm_prefix
}
