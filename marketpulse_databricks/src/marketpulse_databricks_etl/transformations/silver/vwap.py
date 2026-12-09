from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

from avro_utils import decode_confluent_avro
from pipeline_config import layer_table

# Fallback Avro schema matching schemas/vwap_5m.avsc
VWAP_AVRO_SCHEMA = """{
  "type": "record",
  "name": "vwap_5m_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "product_id", "type": ["null", "string"], "default": null},
    {"name": "window_start", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "window_end", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "vwap", "type": ["null", {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 8}], "default": null},
    {"name": "total_volume", "type": ["null", {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 12}], "default": null},
    {"name": "trade_count", "type": ["null", "long"], "default": null}
  ]
}"""


@dp.table(
    name=layer_table("silver", "vwap"),
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
    cluster_by=["product_id", "window_start"],
)
# Data Quality Expectations for 5-minute VWAP
@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL AND length(trim(product_id)) > 0")
@dp.expect_or_drop("valid_window", "window_start IS NOT NULL AND window_end IS NOT NULL AND window_end > window_start")
@dp.expect_or_drop("positive_vwap", "vwap > 0")
@dp.expect_or_drop("non_negative_volume", "total_volume >= 0 AND trade_count >= 0")
def vwap():

    # 1. Read raw streaming table from Bronze
    raw_vwap = spark.readStream.table(layer_table("bronze", "vwap_5m"))

    # 2. Decode Confluent Avro wire payload
    deserialized = decode_confluent_avro(
        raw_vwap,
        topic="vwap.5m",
        fallback_schema=VWAP_AVRO_SCHEMA,
        output_col="vwap_data",
        dbutils_obj=dbutils,
    )

    # 3. Project typed fields and lineage
    typed_vwap = deserialized.select(
        col("vwap_data.product_id").cast("string").alias("product_id"),
        col("vwap_data.window_start").alias("window_start"),
        col("vwap_data.window_end").alias("window_end"),
        col("vwap_data.vwap").alias("vwap"),
        col("vwap_data.total_volume").alias("total_volume"),
        col("vwap_data.trade_count").alias("trade_count"),
        # Lineage metadata
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("ingested_at").alias("bronze_ingested_at"),
        current_timestamp().alias("silver_processed_at"),
    )

    # 4. Event-time watermarking & bounded deduplication on composite key
    return (
        typed_vwap
        .withWatermark("window_end", "1 hour")
        .dropDuplicatesWithinWatermark(["product_id", "window_start", "window_end"])
    )
