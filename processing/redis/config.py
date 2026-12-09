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

REDIS_CONFIG: dict = {
    "host": os.getenv("REDIS_HOST", "localhost"),
    "port": int(os.getenv("REDIS_PORT", "6379")),
    "db": int(os.getenv("REDIS_DB", "0")),
    "decode_responses": True,
    "socket_keepalive": True,
    "socket_connect_timeout": 5,
    "socket_timeout": 5,
}
_redis_password = os.getenv("REDIS_PASSWORD")
if _redis_password:
    REDIS_CONFIG["password"] = _redis_password

_raw_topics = os.getenv(
    "REDIS_KAFKA_TOPICS",
    "trades.raw,candles.1m,vwap.5m,trades_anomalies_sink",
)
KAFKA_TOPICS = [t.strip() for t in _raw_topics.split(",") if t.strip()]
if os.getenv("ENABLE_CDC_CONSUMER", "false").strip().lower() in ("1", "true", "yes"):
    for _cdc_topic in (
        "cdc.marketpulse.public.product_configs",
        "cdc.marketpulse.public.alert_rules",
    ):
        if _cdc_topic not in KAFKA_TOPICS:
            KAFKA_TOPICS.append(_cdc_topic)

CONSUMER_GROUP_ID = os.getenv("REDIS_CONSUMER_GROUP_ID", "marketpulse-redis-consumer")

CONSUMER_BATCH_SIZE = int(os.getenv("REDIS_CONSUMER_BATCH_SIZE", "1000"))
CONSUMER_POLL_TIMEOUT = float(os.getenv("REDIS_CONSUMER_POLL_TIMEOUT", "0.05"))
CONSUMER_AUTO_COMMIT_INTERVAL_MS = int(os.getenv("REDIS_CONSUMER_COMMIT_INTERVAL_MS", "5000"))
CONSUMER_AUTO_OFFSET_RESET = os.getenv("REDIS_CONSUMER_AUTO_OFFSET_RESET", "latest")
CONSUMER_LOG_INTERVAL_SECONDS = float(os.getenv("REDIS_CONSUMER_LOG_INTERVAL_SECONDS", "5.0"))

REDIS_METRICS_PORT = int(os.getenv("REDIS_METRICS_PORT", "8001"))
REDIS_KEY_TTL_SECONDS = int(os.getenv("REDIS_KEY_TTL_SECONDS", "0"))