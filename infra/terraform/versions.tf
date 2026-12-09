terraform {
  required_version = ">= 1.6.0"

  # Configure remote state via `-backend-config=backend.hcl` (never commit local tfstate).
  backend "s3" {}

  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "~> 2.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

