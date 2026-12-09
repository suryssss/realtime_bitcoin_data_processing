-- ==============================================================================
-- MarketPulse Lite — Real-Time Crypto Data Engineering Platform
-- Databricks SQL / AI-BI Dashboard Queries (Multi-Product Safe)
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- Widget 1: Executive KPI Cards (Per-Product & Cross-Asset)
-- ------------------------------------------------------------------------------

-- 1A: Latest Price & Direction per Asset
SELECT
    product_id,
    close_price AS latest_price,
    price_change,
    price_change_pct,
    candle_type,
    window_end AS as_of_time
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY window_end DESC) AS rn
    FROM marketpulse.gold.price_analysis
)
WHERE rn = 1
ORDER BY product_id;

-- 1B: Total Session Volume & Turnover per Asset
SELECT
    product_id,
    ROUND(SUM(total_volume), 4) AS session_total_volume_coin,
    ROUND(SUM(total_turnover), 2) AS session_total_turnover_usd,
    SUM(total_trades) AS session_total_trades,
    ROUND(SUM(total_turnover) / NULLIF(SUM(total_volume), 0), 2) AS session_cumulative_vwap
FROM marketpulse.gold.market_metrics
GROUP BY product_id
ORDER BY session_total_turnover_usd DESC;

-- 1C: Whale Activity Summary per Asset (>= $100k USD notional)
SELECT
    product_id,
    SUM(whale_trade_count) AS total_whale_trades,
    ROUND(SUM(whale_volume), 4) AS total_whale_volume_coin,
    ROUND(SUM(whale_volume) / NULLIF(SUM(total_volume), 0) * 100, 2) AS whale_volume_percentage
FROM marketpulse.gold.volume_analysis
GROUP BY product_id
ORDER BY total_whale_trades DESC;

-- 1D: Total Anomalies Detected
SELECT
    product_id,
    COUNT(*) AS total_anomalies_detected,
    ROUND(SUM(quantity), 4) AS total_anomalous_coin_volume,
    ROUND(SUM(trade_value), 2) AS total_anomalous_usd_value
FROM marketpulse.silver.anomalies
GROUP BY product_id
ORDER BY total_anomalous_usd_value DESC;


-- ------------------------------------------------------------------------------
-- Widget 2: Candlestick Chart (1-Minute OHLC)
-- ------------------------------------------------------------------------------
SELECT
    product_id,
    window_start,
    window_end,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    trade_count,
    candle_type,
    spread_bps
FROM marketpulse.gold.price_analysis
ORDER BY product_id, window_start ASC;


-- ------------------------------------------------------------------------------
-- Widget 3: Live VWAP vs. Execution Price Benchmark
-- ------------------------------------------------------------------------------
SELECT
    c.product_id,
    c.window_start,
    c.close_price,
    v.vwap AS vwap_5m,
    ROUND(c.close_price - v.vwap, 2) AS price_vwap_spread
FROM marketpulse.gold.price_analysis c
LEFT JOIN marketpulse.silver.vwap v
    ON c.product_id = v.product_id
   AND c.window_end > v.window_start
   AND c.window_end <= v.window_end
ORDER BY c.product_id, c.window_start ASC;


-- ------------------------------------------------------------------------------
-- Widget 4: Volume Segmentation — Retail (<$10k) vs. Mid-Tier vs. Whale (>$100k)
-- ------------------------------------------------------------------------------
SELECT
    product_id,
    window_start,
    retail_volume,
    medium_volume,
    whale_volume,
    whale_volume_ratio * 100 AS whale_volume_pct,
    total_volume
FROM marketpulse.gold.volume_analysis
ORDER BY product_id, window_start ASC;


-- ------------------------------------------------------------------------------
-- Widget 5: Order Flow Sentiment (Buyer vs. Seller Skew)
-- ------------------------------------------------------------------------------
SELECT
    product_id,
    window_start,
    buy_volume,
    sell_volume,
    total_volume,
    buy_ratio,
    CASE
        WHEN buy_ratio > 0.55 THEN 'Bullish'
        WHEN buy_ratio < 0.45 THEN 'Bearish'
        ELSE 'Neutral'
    END AS flow_sentiment
FROM marketpulse.gold.market_metrics
ORDER BY product_id, window_start ASC;


-- ------------------------------------------------------------------------------
-- Widget 6: Trade Anomaly Scatter & Heatmap Feed
-- ------------------------------------------------------------------------------
SELECT
    trade_time,
    product_id,
    anomaly_type,
    trade_value,
    price,
    quantity,
    threshold,
    trade_id
FROM marketpulse.silver.anomalies
ORDER BY trade_time DESC;


-- ------------------------------------------------------------------------------
-- Widget 7: Real-Time Trade Tape (Recent Executions Feed)
-- ------------------------------------------------------------------------------
SELECT
    trade_time,
    product_id,
    side,
    price,
    quantity,
    ROUND(price * quantity, 2) AS trade_value_usd,
    trade_id,
    exchange
FROM marketpulse.silver.trades
ORDER BY trade_time DESC
LIMIT 50;
