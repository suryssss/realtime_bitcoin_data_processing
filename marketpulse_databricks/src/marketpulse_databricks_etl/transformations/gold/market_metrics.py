from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    count,
    current_timestamp,
    max as _max,
    max_by,
    min as _min,
    min_by,
    round as _round,
    struct,
    sum as _sum,
    when,
    window,
)

from pipeline_config import layer_table


@dp.materialized_view(
    name=layer_table("gold", "market_metrics"),
    table_properties={
        "quality": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
    cluster_by=["product_id", "window_start"],
)
def market_metrics():

    # 1. Read cleaned and deduplicated trades from Silver
    silver_trades = spark.read.table(layer_table("silver", "trades"))

    # 2. Compute 1-hour tumbling window aggregations with deterministic tie-breaking
    order_key = struct(col("trade_time"), col("trade_id"))
    metrics = (
        silver_trades
        .groupBy(
            window("trade_time", "1 hour"),
            "product_id",
        )
        .agg(
            # OHLC Price Dynamics
            min_by(col("price"), order_key).alias("open_price"),
            _max("price").alias("high_price"),
            _min("price").alias("low_price"),
            max_by(col("price"), order_key).alias("close_price"),

            # Volume & Turnover
            _sum("quantity").alias("total_volume"),
            _sum(col("price") * col("quantity")).alias("total_turnover"),
            count("trade_id").alias("total_trades"),

            # Order Flow Skew (Buyer vs Seller initiated volume)
            _sum(when(col("side") == "BUY", col("quantity")).otherwise(0)).alias("buy_volume"),
            _sum(when(col("side") == "SELL", col("quantity")).otherwise(0)).alias("sell_volume"),
        )
    )

    # 3. Derive VWAP and Order Flow Ratios safely
    return (
        metrics
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("product_id"),
            col("open_price"),
            col("high_price"),
            col("low_price"),
            col("close_price"),
            when(col("total_volume") > 0, _round(col("total_turnover") / col("total_volume"), 8))
            .otherwise(0)
            .alias("vwap"),
            col("total_volume"),
            col("total_turnover"),
            col("total_trades"),
            col("buy_volume"),
            col("sell_volume"),
            when(col("total_volume") > 0, _round(col("buy_volume") / col("total_volume"), 4))
            .otherwise(0.5)
            .alias("buy_ratio"),
            current_timestamp().alias("gold_updated_at"),
        )
    )
