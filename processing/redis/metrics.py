import logging
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logger = logging.getLogger("marketpulse-redis")

REDIS_CONSUMER_UP = Gauge(
    "marketpulse_redis_consumer_up",
    "Whether the Redis market state consumer is healthy and running",
)

REDIS_MESSAGES_CONSUMED = Counter(
    "marketpulse_redis_messages_consumed_total",
    "Total Kafka messages decoded by the Redis consumer",
    ["topic"],
)

REDIS_WRITES = Counter(
    "marketpulse_redis_writes_total",
    "Total Redis state hash updates applied",
    ["topic"],
)

REDIS_STALE_SKIPPED = Counter(
    "marketpulse_redis_stale_skipped_total",
    "Total stale or duplicate events skipped by layer (memory or redis)",
    ["topic", "layer"],
)

REDIS_DECODE_ERRORS = Counter(
    "marketpulse_redis_decode_errors_total",
    "Total message decode or validation errors in the Redis consumer",
    ["topic", "error_type"],
)

REDIS_FLUSH_RETRIES = Counter(
    "marketpulse_redis_flush_retries_total",
    "Total Redis pipeline flush retries after transient errors",
)

REDIS_FLUSH_DURATION = Histogram(
    "marketpulse_redis_flush_duration_seconds",
    "Duration of Redis pipeline batch flushes in seconds",
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

REDIS_TRACKED_KEYS = Gauge(
    "marketpulse_redis_tracked_keys",
    "Number of distinct Redis keys tracked in the in-memory timestamp cache",
)

REDIS_LAST_EVENT_TIMESTAMP = Gauge(
    "marketpulse_redis_last_event_timestamp_seconds",
    "Latest event timestamp (seconds) written or observed per topic and product",
    ["topic", "product_id"],
)


def start_metrics_server(port: int = 8001) -> None:
    """Start the Prometheus metrics HTTP endpoint for the Redis consumer."""
    if port <= 0:
        logger.info("Redis consumer Prometheus metrics server disabled (port=%d)", port)
        return
    start_http_server(port)
    logger.info("Redis consumer Prometheus metrics available on port %d", port)

