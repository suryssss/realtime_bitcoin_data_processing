-- Operational & CDC Source Schema (Target: Local Docker PostgreSQL with wal_level=logical)
-- Debezium captures changes on these tables into Kafka (cdc.marketpulse.*).

CREATE TABLE IF NOT EXISTS product_configs (
    product_id          TEXT PRIMARY KEY,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    whale_threshold_usd NUMERIC(20, 2) NOT NULL DEFAULT 100000.00,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alert_rules (
    rule_id        SERIAL PRIMARY KEY,
    product_id     TEXT NOT NULL,
    condition_type TEXT NOT NULL,
    threshold      NUMERIC(20, 8) NOT NULL,
    enabled        BOOLEAN NOT NULL DEFAULT TRUE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO product_configs (product_id, is_active, whale_threshold_usd)
VALUES
    ('BTC-USD', TRUE, 100000.00),
    ('ETH-USD', TRUE, 100000.00),
    ('SOL-USD', TRUE, 100000.00)
ON CONFLICT (product_id) DO NOTHING;

