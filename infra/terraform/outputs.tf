output "managed_kafka_topics" {
  description = "Kafka topics managed by Terraform"
  value       = sort(keys(confluent_kafka_topic.marketpulse_topics))
}

output "schema_registry_subjects" {
  description = "Schema Registry subjects configured with FULL compatibility"
  value       = sort(keys(confluent_subject_config.compatibility))
}

output "databricks_secret_scope_name" {
  description = "Databricks secret scope synced for Lakeflow pipelines"
  value       = databricks_secret_scope.marketpulse.name
}

