output "lakehouse_s3_bucket_uri" {
  value       = "s3://${aws_s3_bucket.lakehouse_bucket.bucket}"
  description = "The S3 bucket URI representing the lakehouse"
}

output "glue_catalog_database_name" {
  value       = aws_glue_catalog_database.lakehouse_db.name
  description = "The Glue Catalog Database name"
}

output "glue_role_arn" {
  value       = aws_iam_role.glue_role.arn
  description = "The IAM role ARN for Glue execution"
}
