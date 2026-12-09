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


_PRODUCTS_CACHE_KEY: tuple[str | None, str | None] | None = None
_PRODUCTS_CACHE_VALUE: list[str] = []


def get_supported_products() -> list[str]:
    global _PRODUCTS_CACHE_KEY, _PRODUCTS_CACHE_VALUE
    raw_products = os.getenv("PRODUCTS")
    raw_product_ids = os.getenv("PRODUCT_IDS")
    cache_key = (raw_products, raw_product_ids)
    if _PRODUCTS_CACHE_KEY == cache_key and _PRODUCTS_CACHE_VALUE:
        return _PRODUCTS_CACHE_VALUE

    raw = raw_products or raw_product_ids or "BTC-USD,ETH-USD,SOL-USD"
    parsed = sorted({p.strip().upper() for p in raw.split(",") if p.strip()})
    _PRODUCTS_CACHE_KEY = cache_key
    _PRODUCTS_CACHE_VALUE = parsed
    return parsed


def get_admin_api_key() -> str:
    """Optional API key protecting operational CDC config mutations."""
    return os.getenv("BACKEND_ADMIN_API_KEY", "").strip()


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

