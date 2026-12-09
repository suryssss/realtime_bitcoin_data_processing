import logging
from prometheus_client import Counter, Gauge, start_http_server

logger = logging.getLogger("marketpulse-ingestion")

# WebSocket metrics
WS_CONNECTED = Gauge(
    "marketpulse_ws_connected",
    "Whether the Coinbase WebSocket is connected",
)

WS_MESSAGES_RECEIVED = Counter(
    "marketpulse_ws_messages_received_total",
    "Total WebSocket messages received",
)

WS_RECONNECTIONS = Counter(
    "marketpulse_ws_reconnections_total",
    "Total WebSocket reconnection attempts",
)

WS_EVENTS_RECEIVED = Counter(
    "marketpulse_ws_events_total",
    "Total Coinbase WebSocket market_trades events by event type",
    ["event_type"],
)

LAST_MESSAGE_TIMESTAMP = Gauge(
    "marketpulse_last_message_timestamp_seconds",
    "Unix timestamp of the last WebSocket message received",
)

# Trade processing metrics
TRADES_RECEIVED = Counter(
    "marketpulse_trades_received_total",
    "Total trades parsed from WebSocket messages",
)

TRADES_VALID = Counter(
    "marketpulse_trades_valid_total",
    "Total valid trades",
)

TRADES_INVALID = Counter(
    "marketpulse_trades_invalid_total",
    "Total invalid trades",
)

TRADES_BY_PRODUCT = Counter(
    "marketpulse_trades_by_product_total",
    "Total parsed trades partitioned by product_id and validation status",
    ["product_id", "status"],
)

LAST_TRADE_TIMESTAMP = Gauge(
    "marketpulse_last_trade_timestamp_seconds",
    "Event Unix timestamp (seconds) of the latest valid trade per product",
    ["product_id"],
)

# Kafka metrics
KAFKA_DELIVERED = Counter(
    "marketpulse_kafka_messages_delivered_total",
    "Total Kafka messages successfully delivered",
)

KAFKA_DELIVERY_ERRORS = Counter(
    "marketpulse_kafka_delivery_errors_total",
    "Total Kafka delivery failures",
)

KAFKA_PUBLISH_ERRORS = Counter(
    "marketpulse_kafka_publish_errors_total",
    "Total synchronous Kafka publishing errors",
)

KAFKA_DELIVERY_BY_PRODUCT = Counter(
    "marketpulse_kafka_delivery_by_product_total",
    "Total Kafka delivery outcomes partitioned by product_id and status",
    ["product_id", "status"],
)


def start_metrics_server(port: int = 8000) -> None:
    """Start the Prometheus metrics HTTP endpoint."""
    start_http_server(port)
    logger.info("Prometheus metrics available on port %d", port)
