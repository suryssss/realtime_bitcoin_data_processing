from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, expr

from avro_utils import decode_confluent_avro
from pipeline_config import layer_table

# Fallback Avro schema matching schemas/trade.avsc
TRADE_AVRO_SCHEMA = """{
  "type": "record",
  "name": "Trade",
  "namespace": "io.marketpulse",
  "fields": [
    {"name": "trade_id", "type": "string"},
    {"name": "product_id", "type": "string"},
    {"name": "price", "type": "string"},
    {"name": "quantity", "type": "string"},
    {"name": "side", "type": "string"},
    {"name": "trade_time", "type": "string"},
    {"name": "exchange", "type": ["null", "string"], "default": null}
  ]
}"""


@dp.table(
    name=layer_table("silver", "trades"),
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
    cluster_by=["product_id", "trade_time"],
)
# Data Quality Expectations: Invalid or unparseable records are dropped and logged in DLT metrics
@dp.expect_or_drop("valid_trade_id", "trade_id IS NOT NULL AND length(trim(trade_id)) > 0")
@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL AND length(trim(product_id)) > 0")
@dp.expect_or_drop("positive_price", "price > 0")
@dp.expect_or_drop("positive_quantity", "quantity > 0")
@dp.expect_or_drop("valid_side", "side IN ('BUY', 'SELL')")
@dp.expect_or_drop("valid_trade_time", "trade_time IS NOT NULL")
def trades():

    # 1. Read raw streaming table from Bronze
    raw_trades = spark.readStream.table(layer_table("bronze", "trades_raw"))

    # 2. Decode Confluent Avro wire payload (Schema Registry if configured, else 5-byte strip fallback)
    deserialized = decode_confluent_avro(
        raw_trades,
        topic="trades.raw",
        fallback_schema=TRADE_AVRO_SCHEMA,
        output_col="trade",
        dbutils_obj=dbutils,
    )

    # 3. Project, cast types safely (try_cast avoids ANSI abort), and preserve lineage metadata
    typed_trades = deserialized.select(
        col("trade.trade_id").cast("string").alias("trade_id"),
        col("trade.product_id").cast("string").alias("product_id"),
        expr("try_cast(trade.price as decimal(20, 8))").alias("price"),
        expr("try_cast(trade.quantity as decimal(20, 12))").alias("quantity"),
        col("trade.side").cast("string").alias("side"),
        expr("try_to_timestamp(trade.trade_time)").alias("trade_time"),
        col("trade.exchange").cast("string").alias("exchange"),
        # Metadata / Lineage columns for auditability
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("ingested_at").alias("bronze_ingested_at"),
        current_timestamp().alias("silver_processed_at"),
    )

    # 4. Event-time watermarking & bounded deduplication per (product_id, trade_id)
    return (
        typed_trades
        .withWatermark("trade_time", "1 hour")
        .dropDuplicatesWithinWatermark(["product_id", "trade_id"])
    )
