import json
import logging
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger("marketpulse-ingestion")


def normalize_timestamp(timestamp: Any) -> Any:
    """Normalize an ISO-8601 timestamp string to UTC millisecond precision with 'Z' suffix.

    Malformed or non-string values are returned untouched so downstream validation
    records and rejects the trade without crashing the WebSocket loop.
    """
    if not isinstance(timestamp, str) or not timestamp.strip():
        return timestamp

    try:
        parsed_time = datetime.fromisoformat(timestamp.strip().replace("Z", "+00:00"))
        if parsed_time.tzinfo is None:
            return timestamp
        parsed_time = parsed_time.astimezone(timezone.utc)
        return parsed_time.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    except (ValueError, TypeError):
        return timestamp


def _trade_sort_key(trade: dict[str, Any]) -> tuple[int, float, int, str]:
    """Build a deterministic chronological sort key (oldest first)."""
    trade_time = trade.get("trade_time")
    ts_epoch = 0.0
    valid_ts = 1
    if isinstance(trade_time, str):
        try:
            dt = datetime.fromisoformat(trade_time.replace("Z", "+00:00"))
            if dt.tzinfo is not None:
                ts_epoch = dt.timestamp()
                valid_ts = 0
        except ValueError:
            pass

    raw_id = trade.get("trade_id")
    if isinstance(raw_id, str) and raw_id.isdigit():
        return (valid_ts, ts_epoch, 0, f"{int(raw_id):020d}")
    return (valid_ts, ts_epoch, 1, str(raw_id or ""))


def parse_market_trade(message: str | bytes) -> list[dict[str, Any]]:
    """Parse a Coinbase market_trades WebSocket message into normalized trade dicts."""
    try:
        data = json.loads(message)
    except (json.JSONDecodeError, TypeError) as exc:
        logger.warning("Ignoring malformed WebSocket JSON message: %s", exc)
        return []

    if not isinstance(data, dict) or data.get("channel") != "market_trades":
        return []

    normalised_trades: list[dict[str, Any]] = []
    events = data.get("events")
    if not isinstance(events, list):
        return []

    for event in events:
        if not isinstance(event, dict):
            continue

        event_type = event.get("type")
        if event_type not in ("snapshot", "update"):
            continue

        trades = event.get("trades")
        if not isinstance(trades, list):
            continue

        event_trades: list[dict[str, Any]] = []
        for trade in trades:
            if not isinstance(trade, dict):
                continue

            raw_product = trade.get("product_id")
            product_id = raw_product.strip().upper() if isinstance(raw_product, str) else raw_product

            raw_side = trade.get("side")
            side = raw_side.strip().upper() if isinstance(raw_side, str) else raw_side

            raw_trade_id = trade.get("trade_id")
            trade_id = str(raw_trade_id).strip() if raw_trade_id is not None else None

            normalised_trade = {
                "trade_id": trade_id,
                "product_id": product_id,
                "price": trade.get("price"),
                "quantity": trade.get("size"),
                "side": side,
                "trade_time": normalize_timestamp(trade.get("time")),
                "exchange": "COINBASE",
            }
            event_trades.append(normalised_trade)

        # Coinbase snapshot batches arrive newest-first; sort ascending for Kafka/Flink order.
        if len(event_trades) > 1:
            event_trades.sort(key=_trade_sort_key)
        normalised_trades.extend(event_trades)

    return normalised_trades
