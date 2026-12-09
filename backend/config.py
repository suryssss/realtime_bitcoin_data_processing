import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def get_analytics_dsn() -> str:
    """Resolve Neon/analytics Postgres connection DSN."""
    dsn = os.getenv("NEON_DATABASE_URL") or os.getenv("DATABASE_URL")
    if dsn:
        return dsn.strip()

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    dbname = os.getenv("POSTGRES_DB", "marketpulse")
    user = os.getenv("POSTGRES_USER", "marketpulse")
    password = os.getenv("POSTGRES_PASSWORD", "marketpulse")
    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"


def get_cdc_dsn() -> str:
    """Resolve local operational/CDC Postgres connection DSN."""
    dsn = os.getenv("CDC_DATABASE_URL")
    if dsn:
        return dsn.strip()

    host = os.getenv("CDC_POSTGRES_HOST", "localhost")
    port = os.getenv("CDC_POSTGRES_PORT", "5432")
    dbname = os.getenv("CDC_POSTGRES_DB", "marketpulse_cdc")
    user = os.getenv("CDC_POSTGRES_USER", "marketpulse")
    password = os.getenv("CDC_POSTGRES_PASSWORD", "marketpulse")
    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"


def get_supported_products() -> list[str]:
    raw = os.getenv("PRODUCTS") or os.getenv("PRODUCT_IDS", "BTC-USD,ETH-USD,SOL-USD")
    return sorted({p.strip().upper() for p in raw.split(",") if p.strip()})


REDIS_CONFIG: dict = {
    "host": os.getenv("REDIS_HOST", "localhost"),
    "port": int(os.getenv("REDIS_PORT", "6379")),
    "db": int(os.getenv("REDIS_DB", "0")),
    "decode_responses": True,
    "socket_keepalive": True,
    "socket_connect_timeout": 2,
    "socket_timeout": 2,
}
_redis_password = os.getenv("REDIS_PASSWORD")
if _redis_password:
    REDIS_CONFIG["password"] = _redis_password

SUPPORTED_PRODUCTS = get_supported_products()
CORS_ORIGINS = [
    o.strip()
    for o in os.getenv(
        "BACKEND_CORS_ORIGINS",
        "http://localhost:3001,http://127.0.0.1:3001,http://localhost:3000",
    ).split(",")
    if o.strip()
]
WS_POLL_INTERVAL_SECONDS = float(os.getenv("BACKEND_WS_POLL_INTERVAL", "0.5"))

