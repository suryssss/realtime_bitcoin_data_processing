provider "confluent" {
  kafka_id                      = var.confluent_kafka_cluster_id
  kafka_rest_endpoint           = var.confluent_kafka_rest_endpoint
  kafka_api_key                 = var.kafka_api_key
  kafka_api_secret              = var.kafka_api_secret
  schema_registry_id            = var.schema_registry_cluster_id
  schema_registry_rest_endpoint = var.schema_registry_rest_endpoint
  schema_registry_api_key       = var.schema_registry_api_key
  schema_registry_api_secret    = var.schema_registry_api_secret
}

provider "databricks" {
  host  = var.databricks_host
  token = var.databricks_token
}
