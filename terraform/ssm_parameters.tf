# Secret values arrive only through TF_VAR_ environment variables at run time.
# "ephemeral" + "value_wo" (write-only) mean Terraform sends them to AWS but
# never writes them to the plan file or the state file.

variable "source_aws_access_key_id" {
  description = "Access key ID of the course-provided source AWS user."
  type        = string
  sensitive   = true
  ephemeral   = true
}

variable "source_aws_secret_access_key" {
  description = "Secret access key of the course-provided source AWS user."
  type        = string
  sensitive   = true
  ephemeral   = true
}

variable "source_credentials_version" {
  description = "Increase by 1 to push rotated source credentials to SSM."
  type        = number
  default     = 1
}

resource "aws_ssm_parameter" "source_aws" {
  name        = "${local.ssm_prefix}/source/aws"
  description = "Credentials the pipeline uses to read the CDEBite source account."
  type        = "SecureString"
  tier        = "Standard"

  value_wo = jsonencode({
    aws_access_key_id     = var.source_aws_access_key_id
    aws_secret_access_key = var.source_aws_secret_access_key
    region                = var.aws_region
  })
  value_wo_version = var.source_credentials_version
}
