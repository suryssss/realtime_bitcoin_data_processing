resource "confluent_kafka_topic" "marketpulse_topics" {
  for_each = var.kafka_topics

  kafka_cluster {
    id = var.confluent_kafka_cluster_id
  }

  topic_name       = each.key
  partitions_count = each.value.partitions
  rest_endpoint    = var.confluent_kafka_rest_endpoint

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = each.value.retention_ms
  }

  credentials {
    key    = var.kafka_api_key
    secret = var.kafka_api_secret
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_subject_config" "compatibility" {
  for_each = var.schema_registry_subjects

  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint       = var.schema_registry_rest_endpoint
  subject_name        = each.value
  compatibility_level = "FULL"

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }
}

