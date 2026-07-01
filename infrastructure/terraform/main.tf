provider "aws" {
  region = var.aws_region
}

# S3 Bucket for Medallion Lakehouse Layers (Bronze, Silver, Gold)
resource "aws_s3_bucket" "lakehouse_bucket" {
  bucket        = "${var.project_name}-${var.environment}-lakehouse-bucket"
  force_destroy = true

  tags = {
    Name        = "${var.project_name}-lakehouse"
    Environment = var.environment
    Project     = var.project_name
  }
}

# Block all public access to S3
resource "aws_s3_bucket_public_access_block" "lakehouse_bucket_acl" {
  bucket = aws_s3_bucket.lakehouse_bucket.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Glue Catalog Database
resource "aws_glue_catalog_database" "lakehouse_db" {
  name = "${var.project_name}_${var.environment}_db"
}

# IAM Role for Glue Crawlers & Jobs
resource "aws_iam_role" "glue_role" {
  name = "${var.project_name}-${var.environment}-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
      }
    ]
  })
}

# Attach standard AWS policy for Glue execution
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# S3 Read/Write Policy for Glue execution
resource "aws_iam_policy" "s3_access" {
  name        = "${var.project_name}-${var.environment}-s3-policy"
  description = "Read/Write access to the local S3 Lakehouse bucket"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.lakehouse_bucket.arn,
          "${aws_s3_bucket.lakehouse_bucket.arn}/*"
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "glue_s3" {
  role       = aws_iam_role.glue_role.name
  policy_arn = aws_iam_policy.s3_access.arn
}

# Glue Crawler for Silver Parquet files
resource "aws_glue_crawler" "silver_crawler" {
  database_name = aws_glue_catalog_database.lakehouse_db.name
  name          = "${var.project_name}-${var.environment}-silver-crawler"
  role          = aws_iam_role.glue_role.arn

  s3_target {
    path = "s3://${aws_s3_bucket.lakehouse_bucket.bucket}/silver/"
  }

  tags = {
    Environment = var.environment
  }
}
