import time
from typing import Any

import redis.asyncio as aioredis
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from backend.config import REDIS_CONFIG, get_analytics_dsn, get_cdc_dsn


def create_pg_pool() -> AsyncConnectionPool:
    """Create an async psycopg connection pool for Neon/PostgreSQL."""
    return AsyncConnectionPool(
        conninfo=get_analytics_dsn(),
        min_size=1,
        max_size=10,
        open=False,
        kwargs={"autocommit": True, "row_factory": dict_row},
        check=AsyncConnectionPool.check_connection,
    )


def create_cdc_pool() -> AsyncConnectionPool:
    """Create an async psycopg connection pool for the local CDC operational database."""
    return AsyncConnectionPool(
        conninfo=get_cdc_dsn(),
        min_size=0,
        max_size=5,
        open=False,
        kwargs={"autocommit": True, "row_factory": dict_row},
        check=AsyncConnectionPool.check_connection,
    )


def create_redis_client() -> aioredis.Redis:
    """Create an async Redis client for sub-millisecond market state lookups."""
    return aioredis.Redis(**REDIS_CONFIG)


async def fetch_redis_snapshot(redis_client: aioredis.Redis, product_id: str) -> dict[str, Any]:
    """Fetch latest trade, 1m candle, 5m VWAP, and anomaly state in one Redis pipeline."""
    pid = product_id.strip().upper()
    keys = {
        "latest_trade": f"market:{pid}:latest",
        "candle_1m": f"market:{pid}:candle:1m",
        "vwap_5m": f"market:{pid}:vwap:5m",
        "latest_anomaly": f"market:{pid}:anomaly:latest",
    }
    pipe = redis_client.pipeline(transaction=False)
    for key in keys.values():
        pipe.hgetall(key)
    raw_results = await pipe.execute()

    now_ms = int(time.time() * 1000)
    snapshot: dict[str, Any] = {"product_id": pid}
    for section, payload in zip(keys.keys(), raw_results):
        if payload:
            event_ts = payload.get("_event_timestamp")
            if event_ts and str(event_ts).isdigit():
                payload["_age_ms"] = max(0, now_ms - int(event_ts))
            snapshot[section] = payload
        else:
            snapshot[section] = None
    return snapshot

