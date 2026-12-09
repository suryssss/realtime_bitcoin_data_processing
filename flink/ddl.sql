-- ==============================================================================
-- Confluent Cloud Flink SQL Catalog DDL Reference (marketpulse.market_pulse)
-- Documents source tables/views and sink tables referenced by:
--   - flink/candles1m.sql
--   - flink/vwap5m.sql
--   - flink/trade_anomalies_sink.sql
-- ==============================================================================

-- 1. Watermarked view over raw trade stream (deduplicated per product_id + trade_id)
CREATE VIEW IF NOT EXISTS `marketpulse`.`market_pulse`.`trades_valid_time` AS
SELECT
    trade_id,
    product_id,
    price,
    quantity,
    side,
    trade_time,
    exchange,
    event_time_ms
FROM (
    SELECT
        *,
        TO_TIMESTAMP_LTZ(
            UNIX_TIMESTAMP(REPLACE(SUBSTRING(trade_time, 1, 19), 'T', ' ')) * 1000
            + COALESCE(TRY_CAST(SUBSTRING(trade_time, 21, 3) AS BIGINT), 0),
            3
        ) AS event_time_ms,
        ROW_NUMBER() OVER (
            PARTITION BY product_id, trade_id
            ORDER BY $rowtime ASC
        ) AS rn
    FROM `marketpulse`.`market_pulse`.`trades.raw`
    WHERE price IS NOT NULL AND quantity IS NOT NULL
)
WHERE rn = 1;

