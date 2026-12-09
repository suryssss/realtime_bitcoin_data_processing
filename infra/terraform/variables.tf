variable "confluent_kafka_cluster_id" {
  description = "Existing Confluent Cloud Kafka cluster ID (e.g. lkc-xxxxx)"
  type        = string
}

variable "confluent_kafka_rest_endpoint" {
  description = "Confluent Cloud Kafka REST endpoint URL"
  type        = string
}

variable "bootstrap_servers" {
  description = "Kafka bootstrap servers endpoint (host:9092)"
  type        = string
}

variable "kafka_api_key" {
  description = "Confluent Cloud Kafka API key"
  type        = string
  sensitive   = true
}

variable "kafka_api_secret" {
  description = "Confluent Cloud Kafka API secret"
  type        = string
  sensitive   = true
}

variable "schema_registry_cluster_id" {
  description = "Existing Confluent Schema Registry cluster ID (e.g. lsrc-xxxxx)"
  type        = string
}

variable "schema_registry_rest_endpoint" {
  description = "Confluent Cloud Schema Registry URL"
  type        = string
}

variable "schema_registry_api_key" {
  description = "Schema Registry API key"
  type        = string
  sensitive   = true
}

variable "schema_registry_api_secret" {
  description = "Schema Registry API secret"
  type        = string
  sensitive   = true
}

variable "databricks_host" {
  description = "Databricks workspace URL"
  type        = string
}

variable "databricks_token" {
  description = "Databricks personal access token or OAuth token"
  type        = string
  sensitive   = true
}

variable "databricks_secret_scope" {
  description = "Databricks secret scope name used by Lakeflow pipelines"
  type        = string
  default     = "marketpulse"
}

variable "kafka_topics" {
  description = "Kafka topics managed for MarketPulse streaming and CDC"
  type = map(object({
    partitions   = number
    retention_ms = string
  }))
  default = {
    "trades.raw" = {
      partitions   = 3
      retention_ms = "259200000" # 3 days
    }
    "candles.1m" = {
      partitions   = 3
      retention_ms = "604800000" # 7 days
    }
    "vwap.5m" = {
      partitions   = 3
      retention_ms = "604800000" # 7 days
    }
    "trades_anomalies_sink" = {
      partitions   = 3
      retention_ms = "1209600000" # 14 days
    }
    "cdc.marketpulse.public.product_configs" = {
      partitions   = 1
      retention_ms = "604800000"
    }
    "cdc.marketpulse.public.alert_rules" = {
      partitions   = 1
      retention_ms = "604800000"
    }
  }
}

variable "schema_registry_subjects" {
  description = "Avro value subjects enforced with FULL compatibility"
  type        = set(string)
  default = [
    "trades.raw-value",
    "candles.1m-value",
    "vwap.5m-value",
    "trades_anomalies_sink-value",
  ]
}

