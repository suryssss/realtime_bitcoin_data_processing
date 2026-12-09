from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp


def _escape_jaas_value(value: str) -> str:
    """Escape backslashes and single quotes before embedding secrets in a JAAS string."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


def get_layer_schema(layer: str) -> str:
    """Resolve medallion schema name from Spark pipeline configuration, defaulting to layer."""
    spark = SparkSession.getActiveSession()
    if spark is not None:
        return spark.conf.get(f"marketpulse.{layer}_schema", layer)
    return layer


def layer_table(layer: str, table: str) -> str:
    """Resolve 2-level Unity Catalog table identifier (<layer_schema>.<table>)."""
    return f"{get_layer_schema(layer)}.{table}"


def read_kafka_bronze_stream(
    spark: SparkSession,
    dbutils_obj: Any,
    topic: str,
    starting_offsets: str = "earliest",
    secret_scope: str = "marketpulse",
) -> DataFrame:
    """Read raw Kafka events from Confluent Cloud using Databricks Secrets and shaded JAAS."""
    bootstrap_servers = dbutils_obj.secrets.get(scope=secret_scope, key="bootstrap_servers").strip()
    kafka_api_key = _escape_jaas_value(
        dbutils_obj.secrets.get(scope=secret_scope, key="kafka_api_key").strip()
    )
    kafka_api_secret = _escape_jaas_value(
        dbutils_obj.secrets.get(scope=secret_scope, key="kafka_api_secret").strip()
    )

    jaas_config = (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f"username='{kafka_api_key}' "
        f"password='{kafka_api_secret}';"
    )

    kafka_options = {
        "kafka.bootstrap.servers": bootstrap_servers,
        "subscribe": topic,
        "startingOffsets": starting_offsets,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas_config,
        "failOnDataLoss": "false",
    }

    return (
        spark.readStream.format("kafka")
        .options(**kafka_options)
        .load()
        .select(
            "key",
            "value",
            "topic",
            "partition",
            "offset",
            "timestamp",
            "timestampType",
        )
        .withColumn("ingested_at", current_timestamp())
    )

