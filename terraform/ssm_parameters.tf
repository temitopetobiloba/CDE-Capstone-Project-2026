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

# --- Google Sheets service account ---------------------------------------
variable "google_service_account_json" {
  description = "Google service account key JSON for Sheets ingestion. Write-only: never stored in state."
  type        = string
  sensitive   = true
  ephemeral   = true

  validation {
    condition     = can(jsondecode(var.google_service_account_json).client_email)
    error_message = "Must be a Google service account key JSON with a client_email field."
  }
}

variable "google_credentials_version" {
  description = "Bump to push a rotated Google key into SSM."
  type        = number
  default     = 1
}

resource "aws_ssm_parameter" "google_service_account" {
  name             = "${local.ssm_prefix}/google/service_account"
  description      = "Google service account key used to read the CDEBite Google Sheets."
  type             = "SecureString"
  tier             = "Standard"
  value_wo         = var.google_service_account_json
  value_wo_version = var.google_credentials_version
}
