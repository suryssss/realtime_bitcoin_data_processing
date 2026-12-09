import asyncio
import logging
from typing import Any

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


class MarketBroadcastHub:
    """Shared per-product Redis poller that fans out snapshot diffs to all WS subscribers."""

    def __init__(self, poll_interval: float = WS_POLL_INTERVAL_SECONDS):
        self.poll_interval = poll_interval
        self._subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
        self._tasks: dict[str, asyncio.Task] = {}
        self._latest_snapshots: dict[str, dict[str, Any]] = {}
        self._last_fingerprints: dict[str, tuple] = {}

    async def subscribe(
        self, product_id: str, redis_client: Any
    ) -> tuple[asyncio.Queue[dict[str, Any]], dict[str, Any] | None]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=16)
        subs = self._subscribers.setdefault(product_id, set())
        subs.add(queue)

        initial = self._latest_snapshots.get(product_id)
        if initial is None:
            try:
                initial = await fetch_redis_snapshot(redis_client, product_id)
                self._latest_snapshots[product_id] = initial
                self._last_fingerprints[product_id] = _snapshot_fingerprint(initial)
            except Exception as exc:
                logger.warning("Initial Redis snapshot failed for %s: %s", product_id, exc)

        if product_id not in self._tasks or self._tasks[product_id].done():
            self._tasks[product_id] = asyncio.create_task(
                self._poll_product_loop(product_id, redis_client),
                name=f"ws-hub-{product_id}",
            )
        return queue, initial

    async def unsubscribe(self, product_id: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
        subs = self._subscribers.get(product_id)
        if not subs:
            return
        subs.discard(queue)
        if not subs:
            self._subscribers.pop(product_id, None)
            self._latest_snapshots.pop(product_id, None)
            self._last_fingerprints.pop(product_id, None)
            task = self._tasks.pop(product_id, None)
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    async def close(self) -> None:
        tasks = list(self._tasks.values())
        self._tasks.clear()
        self._subscribers.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _poll_product_loop(self, product_id: str, redis_client: Any) -> None:
        backoff = self.poll_interval
        try:
            while product_id in self._subscribers and self._subscribers[product_id]:
                try:
                    snapshot = await fetch_redis_snapshot(redis_client, product_id)
                    backoff = self.poll_interval
                    fingerprint = _snapshot_fingerprint(snapshot)
                    prev_fp = self._last_fingerprints.get(product_id)
                    self._latest_snapshots[product_id] = snapshot
                    if prev_fp is None or fingerprint != prev_fp:
                        self._last_fingerprints[product_id] = fingerprint
                        for q in list(self._subscribers.get(product_id, ())):
                            if q.full():
                                try:
                                    q.get_nowait()
                                except asyncio.QueueEmpty:
                                    pass
                            try:
                                q.put_nowait(snapshot)
                            except asyncio.QueueFull:
                                pass
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("WebSocket hub Redis poll error for %s: %s", product_id, exc)
                    backoff = min(max(backoff * 2.0, self.poll_interval), 5.0)
                await asyncio.sleep(backoff)
        except asyncio.CancelledError:
            pass


def _get_hub(websocket: WebSocket) -> MarketBroadcastHub:
    hub = getattr(websocket.app.state, "ws_hub", None)
    if hub is None:
        hub = MarketBroadcastHub()
        websocket.app.state.ws_hub = hub
    return hub


@router.websocket("/ws/market/{product_id}")
async def market_ws(websocket: WebSocket, product_id: str) -> None:
    """Stream live Redis market snapshots for a product over a shared broadcast hub."""
    pid = product_id.strip().upper()
    if pid not in get_supported_products():
        await websocket.close(code=1008, reason=f"Unsupported product_id: {product_id}")
        return

    await websocket.accept()
    API_WS_CONNECTIONS.labels(product_id=pid).inc()
    hub = _get_hub(websocket)
    queue, initial_snapshot = await hub.subscribe(pid, websocket.app.state.redis)

    try:
        if initial_snapshot is not None:
            await websocket.send_json(initial_snapshot)

        while websocket.client_state == WebSocketState.CONNECTED:
            try:
                snapshot = await asyncio.wait_for(queue.get(), timeout=15.0)
                await websocket.send_json(snapshot)
            except asyncio.TimeoutError:
                continue
            except WebSocketDisconnect:
                break
    except WebSocketDisconnect:
        pass
    finally:
        await hub.unsubscribe(pid, queue)
        API_WS_CONNECTIONS.labels(product_id=pid).dec()

