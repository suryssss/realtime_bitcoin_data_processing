import logging
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logger = logging.getLogger("marketpulse-postgres")

POSTGRES_CONSUMER_UP = Gauge(
    "marketpulse_postgres_consumer_up",
    "Whether the Postgres sink consumer is healthy and connected",
)

POSTGRES_MESSAGES_CONSUMED = Counter(
    "marketpulse_postgres_messages_consumed_total",
    "Total Kafka messages decoded by the Postgres sink consumer",
    ["topic"],
)

POSTGRES_ROWS_WRITTEN = Counter(
    "marketpulse_postgres_rows_written_total",
    "Total rows upserted per PostgreSQL table",
    ["table"],
)

POSTGRES_DECODE_ERRORS = Counter(
    "marketpulse_postgres_decode_errors_total",
    "Total poison-pill decode or validation errors in the Postgres consumer",
    ["topic", "error_type"],
)

POSTGRES_FLUSH_RETRIES = Counter(
    "marketpulse_postgres_flush_retries_total",
    "Total Postgres batch flush retries after transient DB errors",
)

POSTGRES_FLUSH_DURATION = Histogram(
    "marketpulse_postgres_flush_duration_seconds",
    "Duration of Postgres batch upsert transactions in seconds",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)


def start_metrics_server(port: int = 8002) -> None:
    """Start the Prometheus metrics HTTP endpoint for the Postgres consumer."""
    if port <= 0:
        logger.info("Postgres consumer Prometheus metrics server disabled (port=%d)", port)
        return
    start_http_server(port)
    logger.info("Postgres consumer Prometheus metrics available on port %d", port)

