from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    count,
    current_timestamp,
    max as _max,
    round as _round,
    sum as _sum,
    when,
    window,
)


from pipeline_config import layer_table


@dp.materialized_view(
    name=layer_table("gold", "volume_analysis"),
    table_properties={
        "quality": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
    cluster_by=["product_id", "window_start"],
)
def volume_analysis():

    # 1. Read cleaned trades from Silver
    trades = spark.read.table(layer_table("silver", "trades"))
    notional_usd = col("price") * col("quantity")

    # 2. Segment volume into USD-notional trade size tiers over 1-hour windows
    return (
        trades
        .withColumn("notional_usd", notional_usd)
        .groupBy(
            window("trade_time", "1 hour"),
            "product_id",
        )
        .agg(
            # Total volume and trade activity
            _sum("quantity").alias("total_volume"),
            count("trade_id").alias("total_trades"),
            when(count("trade_id") > 0, _round(_sum("quantity") / count("trade_id"), 8))
            .otherwise(0)
            .alias("avg_trade_size"),
            _max("quantity").alias("max_single_trade_size"),

            # Retail Tier (< $10,000 USD notional)
            _sum(when(col("notional_usd") < 10000, col("quantity")).otherwise(0)).alias("retail_volume"),
            count(when(col("notional_usd") < 10000, 1)).alias("retail_trade_count"),

            # Mid-tier ($10,000 to < $100,000 USD notional)
            _sum(
                when((col("notional_usd") >= 10000) & (col("notional_usd") < 100000), col("quantity")).otherwise(0)
            ).alias("medium_volume"),
            count(
                when((col("notional_usd") >= 10000) & (col("notional_usd") < 100000), 1)
            ).alias("medium_trade_count"),

            # Whale Tier (>= $100,000 USD notional)
            _sum(when(col("notional_usd") >= 100000, col("quantity")).otherwise(0)).alias("whale_volume"),
            count(when(col("notional_usd") >= 100000, 1)).alias("whale_trade_count"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("product_id"),
            col("total_volume"),
            col("total_trades"),
            col("avg_trade_size"),
            col("max_single_trade_size"),
            col("retail_volume"),
            col("retail_trade_count"),
            col("medium_volume"),
            col("medium_trade_count"),
            col("whale_volume"),
            col("whale_trade_count"),
            when(col("total_volume") > 0, _round(col("whale_volume") / col("total_volume"), 4))
            .otherwise(0)
            .alias("whale_volume_ratio"),
            current_timestamp().alias("gold_updated_at"),
        )
    )
