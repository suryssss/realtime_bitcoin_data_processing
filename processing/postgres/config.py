import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parents[2]
load_dotenv(BASE_DIR / ".env")

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("BOOTSTRAP_SERVERS"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.getenv("KAFKA_API_KEY"),
    "sasl.password": os.getenv("KAFKA_API_SECRET"),
}

SCHEMA_REGISTRY_API_KEY = (
    os.getenv("SCHEMA_REGISTRY_API_KEY") or os.getenv("SCHEMA_REGISTRY_API")
)
SCHEMA_REGISTRY_API_SECRET = (
    os.getenv("SCHEMA_REGISTRY_API_SECRET") or os.getenv("SCHEMA_REGISTRY_SECRET")
)

SCHEMA_REGISTRY_CONFIG = {
    "url": os.getenv("SCHEMA_REGISTRY_URL"),
    "basic.auth.user.info": (
        f"{SCHEMA_REGISTRY_API_KEY}:{SCHEMA_REGISTRY_API_SECRET}"
    ),
}


def get_analytics_dsn() -> str:
    """Resolve Postgres connection DSN (prefers NEON_DATABASE_URL / DATABASE_URL)."""
    dsn = os.getenv("NEON_DATABASE_URL") or os.getenv("DATABASE_URL")
    if dsn:
        return dsn.strip()

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    dbname = os.getenv("POSTGRES_DB", "marketpulse")
    user = os.getenv("POSTGRES_USER", "marketpulse")
    password = os.getenv("POSTGRES_PASSWORD", "marketpulse")
    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"


_raw_topics = os.getenv(
    "POSTGRES_KAFKA_TOPICS",
    "candles.1m,vwap.5m,trades_anomalies_sink",
)
KAFKA_TOPICS = [t.strip() for t in _raw_topics.split(",") if t.strip()]

CONSUMER_GROUP_ID = os.getenv("POSTGRES_CONSUMER_GROUP_ID", "marketpulse-postgres-consumer")
CONSUMER_BATCH_SIZE = int(os.getenv("POSTGRES_CONSUMER_BATCH_SIZE", "500"))
CONSUMER_POLL_TIMEOUT = float(os.getenv("POSTGRES_CONSUMER_POLL_TIMEOUT", "0.2"))
CONSUMER_AUTO_COMMIT_INTERVAL_MS = int(os.getenv("POSTGRES_CONSUMER_COMMIT_INTERVAL_MS", "5000"))
CONSUMER_AUTO_OFFSET_RESET = os.getenv("POSTGRES_CONSUMER_AUTO_OFFSET_RESET", "earliest")
CONSUMER_LOG_INTERVAL_SECONDS = float(os.getenv("POSTGRES_CONSUMER_LOG_INTERVAL_SECONDS", "10.0"))

POSTGRES_METRICS_PORT = int(os.getenv("POSTGRES_METRICS_PORT", "8002"))
TRADES_RETENTION_HOURS = int(os.getenv("POSTGRES_TRADES_RETENTION_HOURS", "24"))
PRUNE_INTERVAL_SECONDS = float(os.getenv("POSTGRES_PRUNE_INTERVAL_SECONDS", "600.0"))

