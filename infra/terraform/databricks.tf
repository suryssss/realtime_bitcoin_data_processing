resource "databricks_secret_scope" "marketpulse" {
  name = var.databricks_secret_scope
}

locals {
  databricks_secrets = {
    bootstrap_servers          = var.bootstrap_servers
    kafka_api_key              = var.kafka_api_key
    kafka_api_secret           = var.kafka_api_secret
    schema_registry_url        = var.schema_registry_rest_endpoint
    schema_registry_api_key    = var.schema_registry_api_key
    schema_registry_api_secret = var.schema_registry_api_secret
  }
}

resource "databricks_secret" "pipeline_secrets" {
  for_each = local.databricks_secrets

  key          = each.key
  string_value = each.value
  scope        = databricks_secret_scope.marketpulse.id
}

