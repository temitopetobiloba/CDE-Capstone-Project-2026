terraform {
  backend "s3" {
    bucket       = "cde-bites-tfstate-880198703325"
    key          = "cdebite/terraform.tfstate"
    region       = "eu-central-1"
    encrypt      = true
    use_lockfile = true
  }
}
