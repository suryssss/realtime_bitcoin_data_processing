import asyncio
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from backend.config import WS_POLL_INTERVAL_SECONDS, get_supported_products
from backend.db import fetch_redis_snapshot
from backend.metrics import API_WS_CONNECTIONS

router = APIRouter()
logger = logging.getLogger("marketpulse-api")


def _snapshot_fingerprint(snapshot: dict) -> tuple:
    """Extract event timestamps/sequences across sections to emit diffs only on updates."""
    return tuple(
        (
            section,
            (snapshot.get(section) or {}).get("_event_timestamp"),
            (snapshot.get(section) or {}).get("_event_seq"),
        )
        for section in ("latest_trade", "candle_1m", "vwap_5m", "latest_anomaly")
    )


@router.websocket("/ws/market/{product_id}")
async def market_ws(websocket: WebSocket, product_id: str) -> None:
    """Stream live Redis market snapshots for a product over WebSocket."""
    pid = product_id.strip().upper()
    if pid not in get_supported_products():
        await websocket.close(code=1008, reason=f"Unsupported product_id: {product_id}")
        return

    await websocket.accept()
    API_WS_CONNECTIONS.labels(product_id=pid).inc()
    last_fingerprint = None

    try:
        while websocket.client_state == WebSocketState.CONNECTED:
            try:
                snapshot = await fetch_redis_snapshot(websocket.app.state.redis, pid)
                fingerprint = _snapshot_fingerprint(snapshot)
                if last_fingerprint is None or fingerprint != last_fingerprint:
                    await websocket.send_json(snapshot)
                    last_fingerprint = fingerprint
            except WebSocketDisconnect:
                break
            except Exception as exc:
                logger.warning("WebSocket poll error for %s: %s", pid, exc)

            await asyncio.sleep(WS_POLL_INTERVAL_SECONDS)
    except WebSocketDisconnect:
        pass
    finally:
        API_WS_CONNECTIONS.labels(product_id=pid).dec()

