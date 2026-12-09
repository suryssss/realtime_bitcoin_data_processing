import asyncio
import json
import logging
import os
import signal
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

import websockets
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

load_dotenv(BASE_DIR / ".env")

from ingestion.event_parser import parse_market_trade  # noqa: E402
from ingestion.metrics import (  # noqa: E402
    KAFKA_PUBLISH_ERRORS,
    LAST_MESSAGE_TIMESTAMP,
    LAST_TRADE_TIMESTAMP,
    TRADES_BY_PRODUCT,
    TRADES_INVALID,
    TRADES_RECEIVED,
    TRADES_VALID,
    WS_CONNECTED,
    WS_EVENTS_RECEIVED,
    WS_MESSAGES_RECEIVED,
    WS_RECONNECTIONS,
    start_metrics_server,
)
from ingestion.producer import (  # noqa: E402
    create_avro_serializer,
    create_producer,
    publish_trade,
)
from ingestion.validator import get_supported_products, validate_trade  # noqa: E402
from processing.common.tracing import shutdown_tracing  # noqa: E402

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("marketpulse-ingestion")

WS_URL = os.getenv("COINBASE_WS_URL", "wss://advanced-trade-ws.coinbase.com")
PRODUCT_IDS = sorted(list(get_supported_products()))
METRICS_PORT = int(os.getenv("INGESTION_METRICS_PORT", "8000"))
LOG_INTERVAL_SECONDS = float(os.getenv("INGESTION_LOG_INTERVAL_SECONDS", "10.0"))

INITIAL_RETRY_DELAY = 1
MAX_RETRY_DELAY = 60


def _update_trade_event_timestamp(trade: dict) -> None:
    """Record the latest valid trade event timestamp per product for lag monitoring."""
    product_id = trade.get("product_id")
    trade_time = trade.get("trade_time")
    if not product_id or not isinstance(trade_time, str):
        return
    try:
        dt = datetime.fromisoformat(trade_time.replace("Z", "+00:00"))
        LAST_TRADE_TIMESTAMP.labels(product_id=product_id).set(dt.timestamp())
    except ValueError:
        pass


def _inspect_ws_frame(message: str | bytes) -> tuple[list[str], str | None]:
    """Extract market_trades event types and surface any Coinbase error frame."""
    try:
        data = json.loads(message)
    except (json.JSONDecodeError, TypeError):
        return [], None
    if not isinstance(data, dict):
        return [], None
    if data.get("type") == "error":
        return [], str(data.get("message") or data)
    if data.get("channel") != "market_trades":
        return [], None
    event_types: list[str] = []
    for event in data.get("events", []):
        if isinstance(event, dict):
            ev_type = event.get("type")
            event_types.append(ev_type if ev_type in ("snapshot", "update") else "other")
    return event_types, None


async def connect_to_coinbase(
    producer,
    avro_serializer,
    stop_event: threading.Event | None = None,
) -> None:
    """Connect to Coinbase WebSocket, validate trades, and publish Avro records to Kafka."""
    retry_delay = INITIAL_RETRY_DELAY
    ever_connected = False
    shutdown_flag = stop_event or threading.Event()

    while not shutdown_flag.is_set():
        try:
            logger.info("Connecting to Coinbase WebSocket (%s)...", WS_URL)

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
            ) as websocket:
                WS_CONNECTED.set(1)
                ever_connected = True
                retry_delay = INITIAL_RETRY_DELAY

                for channel in ("market_trades", "heartbeats"):
                    subscription = {
                        "type": "subscribe",
                        "product_ids": PRODUCT_IDS,
                        "channel": channel,
                    }
                    await websocket.send(json.dumps(subscription))
                logger.info("Connected to Coinbase and subscribed to %s", PRODUCT_IDS)

                last_summary_at = time.monotonic()
                period_valid = 0
                period_invalid = 0

                while not shutdown_flag.is_set():
                    try:
                        message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        producer.poll(0)
                        continue

                    WS_MESSAGES_RECEIVED.inc()
                    LAST_MESSAGE_TIMESTAMP.set(time.time())

                    event_types, ws_error = _inspect_ws_frame(message)
                    if ws_error:
                        logger.error("Coinbase WebSocket error frame: %s", ws_error)
                        continue

                    for ev_type in event_types:
                        WS_EVENTS_RECEIVED.labels(event_type=ev_type).inc()

                    trades = parse_market_trade(message)
                    TRADES_RECEIVED.inc(len(trades))

                    for trade in trades:
                        product_id = str(trade.get("product_id") or "UNKNOWN")
                        is_valid, errors = validate_trade(trade)

                        if is_valid:
                            TRADES_VALID.inc()
                            TRADES_BY_PRODUCT.labels(product_id=product_id, status="valid").inc()
                            _update_trade_event_timestamp(trade)
                            period_valid += 1
                            logger.debug("Valid trade | product_id=%s | trade_id=%s", product_id, trade.get("trade_id"))

                            try:
                                publish_trade(producer, avro_serializer, trade)
                            except Exception as pe:
                                KAFKA_PUBLISH_ERRORS.inc()
                                logger.error("Kafka publishing error | product_id=%s | err=%s", product_id, pe)
                        else:
                            TRADES_INVALID.inc()
                            TRADES_BY_PRODUCT.labels(product_id=product_id, status="invalid").inc()
                            period_invalid += 1
                            logger.warning("Invalid trade rejected | trade=%s | errors=%s", trade, errors)

                    # Serve Kafka delivery callbacks even when idle between bursts.
                    producer.poll(0)

                    now = time.monotonic()
                    if now - last_summary_at >= LOG_INTERVAL_SECONDS:
                        if period_valid > 0 or period_invalid > 0:
                            logger.info(
                                "Ingestion summary | valid=%d | invalid=%d | rate=%.1f trades/s",
                                period_valid,
                                period_invalid,
                                (period_valid + period_invalid) / (now - last_summary_at),
                            )
                        last_summary_at = now
                        period_valid = 0
                        period_invalid = 0

        except websockets.ConnectionClosed as e:
            logger.warning("WebSocket connection closed: %s", e)
        except asyncio.TimeoutError:
            logger.warning("WebSocket connection timed out.")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Unexpected WebSocket error")
        finally:
            WS_CONNECTED.set(0)

        if shutdown_flag.is_set():
            break

        if ever_connected:
            WS_RECONNECTIONS.inc()

        logger.info("Reconnecting in %d seconds...", retry_delay)
        for _ in range(retry_delay):
            if shutdown_flag.is_set():
                break
            await asyncio.sleep(1)
        retry_delay = min(retry_delay * 2, MAX_RETRY_DELAY)


if __name__ == "__main__":
    stop_event = threading.Event()

    def _handle_shutdown(signum: int, _frame) -> None:
        logger.info("Received signal %s; shutting down WebSocket ingestion...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    start_metrics_server(port=METRICS_PORT)

    producer = create_producer()
    avro_serializer = create_avro_serializer()

    try:
        asyncio.run(connect_to_coinbase(producer, avro_serializer, stop_event=stop_event))
    except KeyboardInterrupt:
        stop_event.set()
        logger.info("Stopping WebSocket client...")
    finally:
        WS_CONNECTED.set(0)
        remaining = producer.flush(10)
        if remaining:
            logger.warning("%d messages were not delivered before shutdown.", remaining)
        else:
            logger.info("All pending Kafka messages delivered.")
        shutdown_tracing()
