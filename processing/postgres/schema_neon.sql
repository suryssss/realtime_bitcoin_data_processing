-- Historical Market Analytics Schema (Target: Neon PostgreSQL)
-- Executed idempotently on startup or via `python -m processing.postgres.init_neon`

CREATE TABLE IF NOT EXISTS candles_1m (
    product_id   TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    open_price   NUMERIC(20, 8) NOT NULL,
    high_price   NUMERIC(20, 8) NOT NULL,
    low_price    NUMERIC(20, 8) NOT NULL,
    close_price  NUMERIC(20, 8) NOT NULL,
    volume       NUMERIC(20, 12) NOT NULL,
    trade_count  BIGINT NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_candles_1m_product_time
    ON candles_1m (product_id, window_start DESC);

CREATE TABLE IF NOT EXISTS vwap_5m (
    product_id   TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    vwap         NUMERIC(20, 8) NOT NULL,
    total_volume NUMERIC(20, 12) NOT NULL,
    trade_count  BIGINT NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_vwap_5m_product_time
    ON vwap_5m (product_id, window_start DESC);

CREATE TABLE IF NOT EXISTS anomalies (
    trade_id     TEXT NOT NULL,
    product_id   TEXT NOT NULL,
    trade_time   TIMESTAMPTZ NOT NULL,
    price        NUMERIC(20, 8) NOT NULL,
    quantity     NUMERIC(20, 12) NOT NULL,
    trade_value  NUMERIC(20, 8) NOT NULL,
    anomaly_type TEXT NOT NULL,
    threshold    NUMERIC(20, 8) NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, trade_id)
);

CREATE INDEX IF NOT EXISTS idx_anomalies_trade_time
    ON anomalies (trade_time DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_product_time
    ON anomalies (product_id, trade_time DESC);

CREATE TABLE IF NOT EXISTS trades_recent (
    trade_id     TEXT NOT NULL,
    product_id   TEXT NOT NULL,
    price        NUMERIC(20, 8) NOT NULL,
    quantity     NUMERIC(20, 12) NOT NULL,
    side         TEXT NOT NULL,
    trade_time   TIMESTAMPTZ NOT NULL,
    exchange     TEXT,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, trade_id)
);

CREATE INDEX IF NOT EXISTS idx_trades_recent_product_time
    ON trades_recent (product_id, trade_time DESC);

CREATE INDEX IF NOT EXISTS idx_trades_recent_trade_time
    ON trades_recent (trade_time);

