variable "aws_region" {
  description = "AWS region for all CDEBite resources (Frankfurt, same as the source data)."
  type        = string
  default     = "eu-central-1"
}

variable "environment" {
  description = "Deployment environment, used in names and tags."
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be either \"dev\" or \"prod\"."
  }
}

variable "project" {
  description = "Short project name used as a prefix for resource names."
  type        = string
  default     = "cde-bites"
}
