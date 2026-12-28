#!/usr/bin/env bash
# Prepare this terminal for Terraform. Usage (from repo root): source scripts/tf-env.sh
# Reads values from ~/.aws at run time; contains no secrets itself.
export AWS_PROFILE=cdebite-terraform
export TF_VAR_source_aws_access_key_id="$(aws configure get aws_access_key_id --profile cdebite)"
export TF_VAR_source_aws_secret_access_key="$(aws configure get aws_secret_access_key --profile cdebite)"
echo "Terraform env ready (profile: $AWS_PROFILE)"
export TF_VAR_google_service_account_json="$(aws ssm get-parameter --name /cde-bites/prod/google/service_account --with-decryption --query Parameter.Value --output text --profile cdebite-terraform)"
