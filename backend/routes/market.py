import logging

from fastapi import APIRouter, HTTPException, Query, Request

from backend.config import get_supported_products
from backend.db import fetch_redis_snapshot
from backend.schemas import (
    AnomalyItem,
    CandleItem,
    MarketSnapshotResponse,
    TradeItem,
    VwapItem,
)

router = APIRouter(prefix="/api/v1", tags=["Market"])
logger = logging.getLogger("marketpulse-api")


def validate_product(product_id: str) -> str:
    pid = product_id.strip().upper()
    if pid not in get_supported_products():
        raise HTTPException(status_code=404, detail=f"Unsupported product_id: {product_id}")
    return pid


@router.get("/market/{product_id}/snapshot", response_model=MarketSnapshotResponse)
async def get_market_snapshot(product_id: str, request: Request) -> MarketSnapshotResponse:
    """Return sub-second latest trade, 1m candle, 5m VWAP, and anomaly state from Redis."""
    pid = validate_product(product_id)
    try:
        snapshot = await fetch_redis_snapshot(request.app.state.redis, pid)
    except Exception:
        logger.exception("Redis snapshot lookup failed for %s", pid)
        raise HTTPException(status_code=503, detail="Redis serving cache unavailable")
    return MarketSnapshotResponse(**snapshot)


@router.get("/market/{product_id}/candles", response_model=list[CandleItem])
async def get_candles(
    product_id: str,
    request: Request,
    limit: int = Query(default=200, ge=1, le=1000),
) -> list[CandleItem]:
    """Return recent 1-minute OHLCV candles in chronological ascending order from PostgreSQL."""
    pid = validate_product(product_id)
    query = """
        SELECT product_id, window_start, window_end,
               open_price::float8, high_price::float8, low_price::float8, close_price::float8,
               volume::float8, trade_count
        FROM candles_1m
        WHERE product_id = %s
        ORDER BY window_start DESC
        LIMIT %s
    """
    try:
        async with request.app.state.pg_pool.connection() as conn:
            cur = await conn.execute(query, (pid, limit))
            rows = await cur.fetchall()
    except Exception:
        logger.exception("Candles query failed for %s", pid)
        raise HTTPException(status_code=503, detail="Historical market database unavailable")
    rows.reverse()
    return [CandleItem(**row) for row in rows]


@router.get("/market/{product_id}/vwap", response_model=list[VwapItem])
async def get_vwap_history(
    product_id: str,
    request: Request,
    limit: int = Query(default=100, ge=1, le=1000),
) -> list[VwapItem]:
    """Return recent 5-minute VWAP windows in chronological ascending order from PostgreSQL."""
    pid = validate_product(product_id)
    query = """
        SELECT product_id, window_start, window_end,
               vwap::float8, total_volume::float8, trade_count
        FROM vwap_5m
        WHERE product_id = %s
        ORDER BY window_start DESC
        LIMIT %s
    """
    try:
        async with request.app.state.pg_pool.connection() as conn:
            cur = await conn.execute(query, (pid, limit))
            rows = await cur.fetchall()
    except Exception:
        logger.exception("VWAP query failed for %s", pid)
        raise HTTPException(status_code=503, detail="Historical market database unavailable")
    rows.reverse()
    return [VwapItem(**row) for row in rows]


@router.get("/market/{product_id}/trades", response_model=list[TradeItem])
async def get_recent_trades(
    product_id: str,
    request: Request,
    limit: int = Query(default=50, ge=1, le=500),
) -> list[TradeItem]:
    """Return most recent trades for a product from PostgreSQL."""
    pid = validate_product(product_id)
    query = """
        SELECT trade_id, product_id, price::float8, quantity::float8,
               side, trade_time, exchange
        FROM trades_recent
        WHERE product_id = %s
        ORDER BY trade_time DESC
        LIMIT %s
    """
    try:
        async with request.app.state.pg_pool.connection() as conn:
            cur = await conn.execute(query, (pid, limit))
            rows = await cur.fetchall()
    except Exception:
        logger.exception("Recent trades query failed for %s", pid)
        raise HTTPException(status_code=503, detail="Historical market database unavailable")
    return [TradeItem(**row) for row in rows]


@router.get("/anomalies", response_model=list[AnomalyItem])
async def get_anomalies(
    request: Request,
    product_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
) -> list[AnomalyItem]:
    """Return recent large-trade anomalies across all products or for one product."""
    if product_id is not None:
        pid = validate_product(product_id)
        query = """
            SELECT trade_id, product_id, trade_time,
                   price::float8, quantity::float8, trade_value::float8,
                   anomaly_type, threshold::float8
            FROM anomalies
            WHERE product_id = %s
            ORDER BY trade_time DESC
            LIMIT %s
        """
        params: tuple = (pid, limit)
    else:
        query = """
            SELECT trade_id, product_id, trade_time,
                   price::float8, quantity::float8, trade_value::float8,
                   anomaly_type, threshold::float8
            FROM anomalies
            ORDER BY trade_time DESC
            LIMIT %s
        """
        params = (limit,)

    try:
        async with request.app.state.pg_pool.connection() as conn:
            cur = await conn.execute(query, params)
            rows = await cur.fetchall()
    except Exception:
        logger.exception("Anomalies query failed (product_id=%s)", product_id)
        raise HTTPException(status_code=503, detail="Historical market database unavailable")
    return [AnomalyItem(**row) for row in rows]

