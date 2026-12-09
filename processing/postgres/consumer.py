import logging
import os
import signal
import struct
import sys
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.error import SerializationError
from confluent_kafka.schema_registry import SchemaRegistryClient

BASE_DIR = Path(__file__).resolve().parents[2]
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from processing.common.kafka_avro import (  # noqa: E402
    FastAvroDecoder,
    TransientDecoderError,
    commit_stored_offsets,
)
from processing.common.tracing import (  # noqa: E402
    init_tracing,
    shutdown_tracing,
    start_linked_consumer_span,
)
from processing.postgres.config import (  # noqa: E402
    CONSUMER_AUTO_COMMIT_INTERVAL_MS,
    CONSUMER_AUTO_OFFSET_RESET,
    CONSUMER_BATCH_SIZE,
    CONSUMER_GROUP_ID,
    CONSUMER_LOG_INTERVAL_SECONDS,
    CONSUMER_POLL_TIMEOUT,
    KAFKA_CONFIG,
    KAFKA_TOPICS,
    POSTGRES_METRICS_PORT,
    PRUNE_INTERVAL_SECONDS,
    SCHEMA_REGISTRY_CONFIG,
    TRADES_RETENTION_HOURS,
    get_analytics_dsn,
)
from processing.postgres.init_neon import apply_neon_schema  # noqa: E402
from processing.postgres.metrics import (  # noqa: E402
    POSTGRES_CONSUMER_UP,
    POSTGRES_DECODE_ERRORS,
    POSTGRES_FLUSH_DURATION,
    POSTGRES_FLUSH_RETRIES,
    POSTGRES_MESSAGES_CONSUMED,
    POSTGRES_ROWS_WRITTEN,
    start_metrics_server,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("marketpulse-postgres")

UPSERT_CANDLE_SQL = """
INSERT INTO candles_1m (
    product_id, window_start, window_end,
    open_price, high_price, low_price, close_price, volume, trade_count
)
VALUES (
    %(product_id)s, %(window_start)s, %(window_end)s,
    %(open_price)s, %(high_price)s, %(low_price)s, %(close_price)s, %(volume)s, %(trade_count)s
)
ON CONFLICT (product_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    open_price = EXCLUDED.open_price,
    high_price = EXCLUDED.high_price,
    low_price = EXCLUDED.low_price,
    close_price = EXCLUDED.close_price,
    volume = EXCLUDED.volume,
    trade_count = EXCLUDED.trade_count,
    ingested_at = NOW()
WHERE EXCLUDED.window_end > candles_1m.window_end
   OR (EXCLUDED.window_end = candles_1m.window_end AND EXCLUDED.trade_count >= candles_1m.trade_count);
"""

UPSERT_VWAP_SQL = """
INSERT INTO vwap_5m (
    product_id, window_start, window_end,
    vwap, total_volume, trade_count
)
VALUES (
    %(product_id)s, %(window_start)s, %(window_end)s,
    %(vwap)s, %(total_volume)s, %(trade_count)s
)
ON CONFLICT (product_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    vwap = EXCLUDED.vwap,
    total_volume = EXCLUDED.total_volume,
    trade_count = EXCLUDED.trade_count,
    ingested_at = NOW()
WHERE EXCLUDED.window_end > vwap_5m.window_end
   OR (EXCLUDED.window_end = vwap_5m.window_end AND EXCLUDED.trade_count >= vwap_5m.trade_count);
"""

UPSERT_ANOMALY_SQL = """
INSERT INTO anomalies (
    trade_id, product_id, trade_time,
    price, quantity, trade_value, anomaly_type, threshold
)
VALUES (
    %(trade_id)s, %(product_id)s, %(trade_time)s,
    %(price)s, %(quantity)s, %(trade_value)s, %(anomaly_type)s, %(threshold)s
)
ON CONFLICT (product_id, trade_id) DO NOTHING;
"""

UPSERT_TRADE_SQL = """
INSERT INTO trades_recent (
    trade_id, product_id, price, quantity, side, trade_time, exchange
)
VALUES (
    %(trade_id)s, %(product_id)s, %(price)s, %(quantity)s, %(side)s, %(trade_time)s, %(exchange)s
)
ON CONFLICT (product_id, trade_id) DO NOTHING;
"""

PRUNE_TRADES_SQL = """
DELETE FROM trades_recent
WHERE trade_time < NOW() - (%s || ' hours')::INTERVAL;
"""


def _parse_ts(value: datetime | str | int | float) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    return datetime.fromtimestamp(float(value) / 1000.0, tz=timezone.utc)


def _to_decimal(value: Any, field_name: str) -> Decimal:
    if value is None:
        raise ValueError(f"Missing required decimal field: {field_name}")
    return Decimal(str(value))


def normalize_record(topic: str, data: dict[str, Any]) -> tuple[str, tuple[Any, ...], dict[str, Any]]:
    """Validate and convert decoded Avro payload into (table_name, dedup_key, row_dict)."""
    product_id = data.get("product_id")
    if not product_id:
        raise ValueError(f"Missing product_id in {topic} payload")

    if topic == "candles.1m":
        window_start = _parse_ts(data["window_start"])
        window_end = _parse_ts(data["window_end"])
        row = {
            "product_id": str(product_id),
            "window_start": window_start,
            "window_end": window_end,
            "open_price": _to_decimal(data.get("open_price"), "open_price"),
            "high_price": _to_decimal(data.get("high_price"), "high_price"),
            "low_price": _to_decimal(data.get("low_price"), "low_price"),
            "close_price": _to_decimal(data.get("close_price"), "close_price"),
            "volume": _to_decimal(data.get("volume"), "volume"),
            "trade_count": int(data.get("trade_count") or 0),
        }
        return "candles_1m", (row["product_id"], window_start), row

    if topic == "vwap.5m":
        window_start = _parse_ts(data["window_start"])
        window_end = _parse_ts(data["window_end"])
        row = {
            "product_id": str(product_id),
            "window_start": window_start,
            "window_end": window_end,
            "vwap": _to_decimal(data.get("vwap"), "vwap"),
            "total_volume": _to_decimal(data.get("total_volume"), "total_volume"),
            "trade_count": int(data.get("trade_count") or 0),
        }
        return "vwap_5m", (row["product_id"], window_start), row

    if topic in ("trades_anomalies_sink", "trades.anomalies"):
        trade_id = data.get("trade_id")
        if not trade_id:
            raise ValueError("Missing trade_id in anomaly payload")
        row = {
            "trade_id": str(trade_id),
            "product_id": str(product_id),
            "trade_time": _parse_ts(data["trade_time"]),
            "price": _to_decimal(data.get("price"), "price"),
            "quantity": _to_decimal(data.get("quantity"), "quantity"),
            "trade_value": _to_decimal(data.get("trade_value"), "trade_value"),
            "anomaly_type": str(data.get("anomaly_type") or "UNKNOWN"),
            "threshold": _to_decimal(data.get("threshold"), "threshold"),
        }
        return "anomalies", (row["product_id"], row["trade_id"]), row

    if topic == "trades.raw":
        trade_id = data.get("trade_id")
        if not trade_id:
            raise ValueError("Missing trade_id in trade payload")
        row = {
            "trade_id": str(trade_id),
            "product_id": str(product_id),
            "price": _to_decimal(data.get("price"), "price"),
            "quantity": _to_decimal(data.get("quantity"), "quantity"),
            "side": str(data.get("side") or "").upper(),
            "trade_time": _parse_ts(data["trade_time"]),
            "exchange": data.get("exchange"),
        }
        return "trades_recent", (row["product_id"], row["trade_id"]), row

    raise ValueError(f"Unsupported topic for Postgres sink: {topic}")


TABLE_SQL = {
    "candles_1m": UPSERT_CANDLE_SQL,
    "vwap_5m": UPSERT_VWAP_SQL,
    "anomalies": UPSERT_ANOMALY_SQL,
    "trades_recent": UPSERT_TRADE_SQL,
}


class PostgresSinkConsumer:
    """Batched Kafka consumer writing historical market streams to Neon/PostgreSQL."""

    def __init__(
        self,
        dsn: str,
        decoder: FastAvroDecoder,
        batch_size: int = CONSUMER_BATCH_SIZE,
        poll_timeout: float = CONSUMER_POLL_TIMEOUT,
        log_interval: float = CONSUMER_LOG_INTERVAL_SECONDS,
        retention_hours: int = TRADES_RETENTION_HOURS,
        prune_interval: float = PRUNE_INTERVAL_SECONDS,
        conn_factory: Any = None,
    ):
        self.dsn = dsn
        self.decoder = decoder
        self.batch_size = batch_size
        self.poll_timeout = poll_timeout
        self.log_interval = log_interval
        self.retention_hours = retention_hours
        self.prune_interval = prune_interval
        self._conn_factory = conn_factory or psycopg.connect
        self._conn: psycopg.Connection | None = None

        self._period_start = time.monotonic()
        self._period_consumed = 0
        self._period_written = 0
        self._period_errors = 0
        self._last_prune = time.monotonic()
        self._tracer = init_tracing("marketpulse-postgres-consumer")
        self._batch_trace_headers: list[Any] = []

    def _ensure_connection(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = self._conn_factory(self.dsn)
        return self._conn

    def _reset_connection(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def close(self) -> None:
        self._reset_connection()

    def prepare_batch(
        self, msgs: list[Any]
    ) -> tuple[dict[str, dict[tuple[Any, ...], dict[str, Any]]], dict[tuple[str, int], int], dict[str, int]]:
        """Decode and deduplicate a Kafka batch per destination table."""
        decoded_items: list[tuple[str, tuple[str, int], int, str, tuple[Any, ...], dict[str, Any], Any]] = []
        poison_pills: list[tuple[str, tuple[str, int], int, Exception, Any]] = []
        tombstones: list[tuple[tuple[str, int], int]] = []

        # Stage 1: Decode entire batch before mutating metrics or offsets on TransientDecoderError.
        for msg in msgs:
            err = msg.error()
            if err is not None:
                if err.code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka error: %s", err)
                continue

            topic = msg.topic()
            tp_key = (topic, msg.partition())
            next_offset = msg.offset() + 1
            raw_value = msg.value()

            if raw_value is None:
                tombstones.append((tp_key, next_offset))
                continue

            try:
                data = self.decoder.decode(raw_value, topic)
                table_name, pk, row = normalize_record(topic, data)
            except TransientDecoderError:
                raise
            except (SerializationError, ValueError, TypeError, KeyError, EOFError, struct.error) as exc:
                poison_pills.append((topic, tp_key, next_offset, exc, msg))
                continue

            msg_headers = msg.headers() if hasattr(msg, "headers") else None
            decoded_items.append((topic, tp_key, next_offset, table_name, pk, row, msg_headers))

        table_batches: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {
            table: {} for table in TABLE_SQL
        }
        batch_offsets: dict[tuple[str, int], int] = {}
        stats = {"consumed": 0, "errors": 0}
        batch_headers: list[Any] = []

        for tp_key, next_offset in tombstones:
            batch_offsets[tp_key] = max(batch_offsets.get(tp_key, -1), next_offset)

        for topic, tp_key, next_offset, exc, msg in poison_pills:
            stats["errors"] += 1
            batch_offsets[tp_key] = max(batch_offsets.get(tp_key, -1), next_offset)
            POSTGRES_DECODE_ERRORS.labels(topic=topic, error_type=type(exc).__name__).inc()
            logger.exception(
                "Poison-pill message skipped | topic=%s | partition=%s | offset=%s",
                topic,
                msg.partition(),
                msg.offset(),
                exc_info=exc,
            )

        for topic, tp_key, next_offset, table_name, pk, row, msg_headers in decoded_items:
            stats["consumed"] += 1
            batch_offsets[tp_key] = max(batch_offsets.get(tp_key, -1), next_offset)
            POSTGRES_MESSAGES_CONSUMED.labels(topic=topic).inc()
            if msg_headers:
                batch_headers.append(msg_headers)
            table_batches[table_name][pk] = row

        self._batch_trace_headers = batch_headers
        return table_batches, batch_offsets, stats

    def flush_batch(
        self, table_batches: dict[str, dict[tuple[Any, ...], dict[str, Any]]]
    ) -> int:
        """Upsert all tables for this batch in a single PostgreSQL transaction."""
        non_empty = {t: list(rows.values()) for t, rows in table_batches.items() if rows}
        if not non_empty:
            self._batch_trace_headers = []
            return 0

        started = time.perf_counter()
        conn = self._ensure_connection()
        total_rows = 0
        with start_linked_consumer_span(
            self._tracer,
            "postgres.upsert_batch",
            batch_headers=self._batch_trace_headers or None,
            attributes={"db.system": "postgresql", "db.tables": len(non_empty)},
        ):
            try:
                with conn.cursor() as cur:
                    for table_name, rows in non_empty.items():
                        cur.executemany(TABLE_SQL[table_name], rows)
                        count = len(rows)
                        total_rows += count
                        POSTGRES_ROWS_WRITTEN.labels(table=table_name).inc(count)
                conn.commit()
            except Exception:
                try:
                    if not conn.closed:
                        conn.rollback()
                except Exception:
                    pass
                raise
        self._batch_trace_headers = []

        POSTGRES_FLUSH_DURATION.observe(time.perf_counter() - started)
        return total_rows

    def _flush_with_retry(
        self,
        table_batches: dict[str, dict[tuple[Any, ...], dict[str, Any]]],
        stop_event: threading.Event,
    ) -> int | None:
        delay = 0.2
        while True:
            try:
                return self.flush_batch(table_batches)
            except psycopg.Error as exc:
                POSTGRES_FLUSH_RETRIES.inc()
                self._reset_connection()
                if stop_event.is_set():
                    logger.warning("Stopping Postgres flush retry during shutdown: %s", exc)
                    return None
                logger.warning("Postgres batch flush failed (%s); retrying in %.1fs", exc, delay)
                if stop_event.wait(delay):
                    return None
                delay = min(delay * 2.0, 5.0)

    def _maybe_prune_trades(self) -> None:
        if self.retention_hours <= 0 or "trades.raw" not in KAFKA_TOPICS:
            return
        now = time.monotonic()
        if now - self._last_prune < self.prune_interval:
            return
        self._last_prune = now
        try:
            conn = self._ensure_connection()
            with conn.cursor() as cur:
                cur.execute(PRUNE_TRADES_SQL, (str(self.retention_hours),))
                deleted = cur.rowcount
            conn.commit()
            if deleted:
                logger.info("Pruned %d expired rows from trades_recent (>%dh)", deleted, self.retention_hours)
        except psycopg.Error as exc:
            logger.warning("Failed to prune trades_recent: %s", exc)
            self._reset_connection()

    @staticmethod
    def store_batch_offsets(
        consumer: Consumer,
        batch_offsets: dict[tuple[str, int], int],
        assigned_partitions: set[tuple[str, int]] | None,
    ) -> None:
        if not batch_offsets:
            return
        offsets = [
            TopicPartition(topic, partition, offset)
            for (topic, partition), offset in batch_offsets.items()
            if assigned_partitions is None or (topic, partition) in assigned_partitions
        ]
        if offsets:
            try:
                consumer.store_offsets(offsets=offsets)
            except KafkaException as exc:
                logger.warning("Failed to store offsets after Postgres flush: %s", exc)

    def _maybe_log_summary(self, force: bool = False) -> None:
        now = time.monotonic()
        elapsed = now - self._period_start
        if not force and elapsed < self.log_interval:
            return

        if self._period_consumed > 0 or self._period_errors > 0:
            rate = self._period_consumed / elapsed if elapsed > 0 else 0.0
            logger.info(
                "Postgres throughput | consumed=%d | rows_written=%d | errors=%d | rate=%.1f msg/s",
                self._period_consumed,
                self._period_written,
                self._period_errors,
                rate,
            )

        self._period_start = now
        self._period_consumed = 0
        self._period_written = 0
        self._period_errors = 0

    def run(
        self,
        consumer: Consumer,
        stop_event: threading.Event,
        assigned_partitions: set[tuple[str, int]],
    ) -> None:
        while not stop_event.is_set():
            msgs = consumer.consume(num_messages=self.batch_size, timeout=self.poll_timeout)
            if not msgs:
                self._maybe_prune_trades()
                self._maybe_log_summary(force=False)
                continue

            decode_delay = 0.5
            decoded = None
            while not stop_event.is_set():
                try:
                    decoded = self.prepare_batch(msgs)
                    break
                except TransientDecoderError as exc:
                    logger.warning(
                        "Transient decoder error; retaining batch and retrying in %.1fs: %s",
                        decode_delay,
                        exc,
                    )
                    if stop_event.wait(decode_delay):
                        break
                    decode_delay = min(decode_delay * 2.0, 5.0)

            if decoded is None:
                break
            table_batches, batch_offsets, stats = decoded

            rows_written = self._flush_with_retry(table_batches, stop_event)
            if rows_written is None:
                break

            self.store_batch_offsets(consumer, batch_offsets, assigned_partitions)
            self._period_consumed += stats["consumed"]
            self._period_written += rows_written
            self._period_errors += stats["errors"]
            self._maybe_prune_trades()
            self._maybe_log_summary(force=False)

        self._maybe_log_summary(force=True)


def wait_for_postgres(dsn: str, stop_event: threading.Event, conn_factory: Any = psycopg.connect) -> bool:
    """Connect and apply schema idempotently at startup with exponential backoff."""
    delay = 0.5
    while not stop_event.is_set():
        try:
            with conn_factory(dsn) as conn:
                apply_neon_schema(conn)
            return True
        except psycopg.Error as exc:
            logger.warning("PostgreSQL unavailable at startup (%s); retrying in %.1fs", exc, delay)
            if stop_event.wait(delay):
                return False
            delay = min(delay * 2.0, 10.0)
    return False


def create_kafka_consumer(assigned_partitions: set[tuple[str, int]]) -> Consumer:
    consumer_config = {
        **KAFKA_CONFIG,
        "group.id": CONSUMER_GROUP_ID,
        "auto.offset.reset": CONSUMER_AUTO_OFFSET_RESET,
        "enable.auto.commit": True,
        "auto.commit.interval.ms": CONSUMER_AUTO_COMMIT_INTERVAL_MS,
        "enable.auto.offset.store": False,
        "max.poll.interval.ms": 300000,
    }
    consumer = Consumer(consumer_config)

    def on_assign(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            assigned_partitions.add((tp.topic, tp.partition))
        logger.info("Partitions assigned: %s", [(tp.topic, tp.partition) for tp in partitions])

    def on_revoke(c: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            assigned_partitions.discard((tp.topic, tp.partition))
        try:
            commit_stored_offsets(c)
        except Exception:
            logger.exception("Failed to commit offsets during revoke")
        logger.info("Partitions revoked: %s", [(tp.topic, tp.partition) for tp in partitions])

    consumer.subscribe(KAFKA_TOPICS, on_assign=on_assign, on_revoke=on_revoke)
    return consumer


def main() -> None:
    stop_event = threading.Event()

    def shutdown_handler(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    start_metrics_server(port=POSTGRES_METRICS_PORT)

    dsn = get_analytics_dsn()
    schema_registry_client = SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)
    decoder = FastAvroDecoder(schema_registry_client, stop_event=stop_event)

    assigned_partitions: set[tuple[str, int]] = set()
    consumer = create_kafka_consumer(assigned_partitions)
    processor = PostgresSinkConsumer(dsn=dsn, decoder=decoder)

    try:
        if not wait_for_postgres(dsn, stop_event):
            logger.info("Shutdown requested before PostgreSQL became available.")
            return

        POSTGRES_CONSUMER_UP.set(1)
        logger.info("Postgres sink consumer started | topics=%s", KAFKA_TOPICS)
        processor.run(consumer, stop_event, assigned_partitions)
    except Exception:
        logger.exception("Postgres sink consumer failed")
    finally:
        POSTGRES_CONSUMER_UP.set(0)
        try:
            commit_stored_offsets(consumer)
        except Exception:
            logger.exception("Failed to commit offsets during shutdown")
        finally:
            consumer.close()
            processor.close()
            shutdown_tracing()
            logger.info("Postgres sink consumer closed")


if __name__ == "__main__":
    main()

