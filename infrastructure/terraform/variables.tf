variable "aws_region" {
  type        = string
  description = "AWS region to deploy resources"
  default     = "us-east-1"
}

variable "project_name" {
  type        = string
  description = "Name of the project showcase portfolio"
  default     = "crypto-medallion"
}

variable "environment" {
  type        = string
  description = "Target deployment environment"
  default     = "dev"
}
