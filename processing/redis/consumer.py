import json
import logging
import os
import signal
import struct
import sys
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import redis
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

from processing.redis.config import (  # noqa: E402
    CONSUMER_AUTO_COMMIT_INTERVAL_MS,
    CONSUMER_AUTO_OFFSET_RESET,
    CONSUMER_BATCH_SIZE,
    CONSUMER_GROUP_ID,
    CONSUMER_LOG_INTERVAL_SECONDS,
    CONSUMER_POLL_TIMEOUT,
    KAFKA_CONFIG,
    KAFKA_TOPICS,
    REDIS_CONFIG,
    REDIS_KEY_TTL_SECONDS,
    REDIS_METRICS_PORT,
    SCHEMA_REGISTRY_CONFIG,
)
from processing.redis.metrics import (  # noqa: E402
    REDIS_CONSUMER_UP,
    REDIS_DECODE_ERRORS,
    REDIS_FLUSH_DURATION,
    REDIS_FLUSH_RETRIES,
    REDIS_LAST_EVENT_TIMESTAMP,
    REDIS_MESSAGES_CONSUMED,
    REDIS_STALE_SKIPPED,
    REDIS_TRACKED_KEYS,
    REDIS_WRITES,
    start_metrics_server,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("marketpulse-redis")

TOPIC_KEY_TEMPLATES = {
    "trades.raw": "market:{}:latest",
    "candles.1m": "market:{}:candle:1m",
    "vwap.5m": "market:{}:vwap:5m",
    "trades.anomalies": "market:{}:anomaly:latest",
    "trades_anomalies_sink": "market:{}:anomaly:latest",
    "cdc.marketpulse.public.product_configs": "config:product:{}",
    "cdc.marketpulse.public.alert_rules": "config:alerts:{}",
}

CDC_PRODUCT_CONFIG_TOPIC = "cdc.marketpulse.public.product_configs"
CDC_ALERT_RULES_TOPIC = "cdc.marketpulse.public.alert_rules"
CDC_TOPICS = {CDC_PRODUCT_CONFIG_TOPIC, CDC_ALERT_RULES_TOPIC}

UPDATE_IF_NEWER_LUA = """
local existing_ts = redis.call('HGET', KEYS[1], '_event_timestamp')
local existing_seq = redis.call('HGET', KEYS[1], '_event_seq')
local incoming_ts = tonumber(ARGV[1])
local incoming_seq = tonumber(ARGV[2]) or 0
local ttl = tonumber(ARGV[3]) or 0
if existing_ts then
    local existing_ts_num = tonumber(existing_ts)
    local existing_seq_num = tonumber(existing_seq) or 0
    if existing_ts_num then
        if existing_ts_num > incoming_ts or (existing_ts_num == incoming_ts and existing_seq_num >= incoming_seq) then
            return {0, existing_ts, tostring(existing_seq_num)}
        end
    end
end
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], unpack(ARGV, 4))
if ttl > 0 then
    redis.call('EXPIRE', KEYS[1], ttl)
end
return {1, ARGV[1], ARGV[2]}
"""


def get_redis_key(topic: str, data: dict[str, Any]) -> str:
    """Resolve the target Redis hash key for a decoded Kafka message."""
    template = TOPIC_KEY_TEMPLATES.get(topic)
    if template is None:
        raise ValueError(f"Unsupported Kafka topic: {topic}")

    product_id = data.get("product_id")
    if not product_id:
        raise ValueError(f"Missing product_id in message from topic: {topic}")

    return template.format(product_id)


def _to_epoch_ms(value: datetime | str | int | float) -> int:
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, str):
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    return int(value)


def get_event_timestamp(topic: str, data: dict[str, Any]) -> int:
    """Extract event time in UTC epoch milliseconds for ordering checks."""
    if topic in ("trades.raw", "trades.anomalies", "trades_anomalies_sink"):
        value = data.get("trade_time")
        if not value:
            raise ValueError(f"Missing trade_time in {topic} message")
        return _to_epoch_ms(value)

    if topic in ("candles.1m", "vwap.5m"):
        value = data.get("window_end")
        if value is None:
            raise ValueError(f"Missing window_end in {topic} message")
        return _to_epoch_ms(value)

    if topic in CDC_TOPICS:
        ts_ms = data.get("_cdc_ts_ms")
        if ts_ms is not None:
            return int(ts_ms)
        fallback_ts = data.get("updated_at") or data.get("created_at")
        if fallback_ts:
            return _to_epoch_ms(fallback_ts)
        return int(time.time() * 1000)

    raise ValueError(f"Unsupported topic: {topic}")


def parse_debezium_event(raw_value: bytes) -> dict[str, Any]:
    """Parse a Debezium JSON CDC envelope (or unwrapped payload) into a normalized dict."""
    decoded = json.loads(raw_value.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError("CDC payload must be a JSON object")
    payload = decoded.get("payload") if isinstance(decoded.get("payload"), dict) else decoded
    op = str(payload.get("op") or "u")
    record = payload.get("before") if op == "d" else (payload.get("after") or payload)
    if not isinstance(record, dict) or not record.get("product_id"):
        raise ValueError("CDC event missing product_id")
    normalized = dict(record)
    normalized["_cdc_op"] = op
    if payload.get("ts_ms") is not None:
        normalized["_cdc_ts_ms"] = int(payload["ts_ms"])
    return normalized


def get_event_sequence(topic: str, data: dict[str, Any]) -> int:
    """Extract monotonic tie-breaker sequence for same-millisecond events."""
    if topic in ("trades.raw", "trades.anomalies", "trades_anomalies_sink"):
        raw_id = data.get("trade_id")
        if raw_id is not None:
            text = str(raw_id).strip()
            if text.isdigit():
                return int(text)
    if topic in ("candles.1m", "vwap.5m"):
        raw_count = data.get("trade_count")
        if raw_count is not None:
            try:
                return max(0, int(raw_count))
            except (TypeError, ValueError):
                return 0
    return 0


def build_lua_args(
    data: dict[str, Any],
    event_timestamp: int,
    event_seq: int = 0,
    ttl_seconds: int = 0,
) -> list[str]:
    """Build flattened ARGV list for the atomic timestamp-guarded HSET script."""
    ts_str = str(event_timestamp)
    seq_str = str(event_seq)
    ttl_str = str(max(0, int(ttl_seconds)))
    args = [ts_str, seq_str, ttl_str]
    for field, value in data.items():
        if field in ("_event_timestamp", "_event_seq"):
            continue
        args.append(field)
        args.append("" if value is None else str(value))
    args.append("_event_timestamp")
    args.append(ts_str)
    args.append("_event_seq")
    args.append(seq_str)
    return args


def wait_for_redis(redis_client: redis.Redis, stop_event: threading.Event) -> bool:
    """Verify Redis availability at startup with exponential backoff."""
    delay = 0.2
    while not stop_event.is_set():
        try:
            redis_client.ping()
            return True
        except redis.RedisError as exc:
            logger.warning("Redis unavailable at startup (%s); retrying in %.1fs", exc, delay)
            if stop_event.wait(delay):
                return False
            delay = min(delay * 2.0, 5.0)
    return False


class MarketStateConsumer:
    """Batched Kafka consumer that coalesces per-key updates and pipelines to Redis."""

    def __init__(
        self,
        redis_client: redis.Redis,
        decoder: FastAvroDecoder,
        batch_size: int = CONSUMER_BATCH_SIZE,
        poll_timeout: float = CONSUMER_POLL_TIMEOUT,
        log_interval: float = CONSUMER_LOG_INTERVAL_SECONDS,
        key_ttl_seconds: int = REDIS_KEY_TTL_SECONDS,
    ):
        self.redis_client = redis_client
        self.decoder = decoder
        self.batch_size = batch_size
        self.poll_timeout = poll_timeout
        self.log_interval = log_interval
        self.key_ttl_seconds = key_ttl_seconds

        self._update_script = redis_client.register_script(UPDATE_IF_NEWER_LUA)
        self.latest_order_cache: dict[str, tuple[int, int]] = {}
        self.product_configs: dict[str, dict[str, Any]] = {}
        self.alert_rules: dict[str, dict[str, dict[str, Any]]] = {}
        self._tracer = init_tracing("marketpulse-redis-consumer")
        self._batch_trace_headers: list[Any] = []

        self._period_start = time.monotonic()
        self._period_consumed = 0
        self._period_written = 0
        self._period_stale = 0
        self._period_errors = 0

    @property
    def latest_ts_cache(self) -> dict[str, int]:
        """Backward-compatible view of the highest cached event timestamp per Redis key."""
        return {k: v[0] for k, v in self.latest_order_cache.items()}

    def coalesce_batch(
        self, msgs: list[Any]
    ) -> tuple[
        dict[str, tuple[int, int, str, dict[str, Any]]],
        dict[tuple[str, int], int],
        dict[str, int],
    ]:
        """Decode a batch of Kafka messages and keep only the newest event per Redis key."""
        decoded_items: list[tuple[str, tuple[str, int], int, str, int, int, dict[str, Any], Any]] = []
        poison_pills: list[tuple[str, tuple[str, int], int, Exception, Any]] = []
        tombstones: list[tuple[tuple[str, int], int]] = []

        # Stage 1: Decode entire batch first so TransientDecoderError leaves zero partial state/metrics.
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
                if topic in CDC_TOPICS:
                    data = parse_debezium_event(raw_value)
                else:
                    data = self.decoder.decode(raw_value, topic)
                redis_key = get_redis_key(topic, data)
                event_ts = get_event_timestamp(topic, data)
                event_seq = get_event_sequence(topic, data)
            except TransientDecoderError:
                # Re-raise transient Schema Registry failures so offsets are NOT committed past this message.
                raise
            except (
                SerializationError,
                json.JSONDecodeError,
                UnicodeDecodeError,
                ValueError,
                TypeError,
                KeyError,
                EOFError,
                struct.error,
            ) as exc:
                poison_pills.append((topic, tp_key, next_offset, exc, msg))
                continue

            msg_headers = msg.headers() if hasattr(msg, "headers") else None
            decoded_items.append((topic, tp_key, next_offset, redis_key, event_ts, event_seq, data, msg_headers))

        # Stage 2: Apply offsets, metrics, and coalescing once decoding of the batch succeeded.
        pending_updates: dict[str, tuple[int, int, str, dict[str, Any]]] = {}
        batch_offsets: dict[tuple[str, int], int] = {}
        stats = {"consumed": 0, "stale": 0, "errors": 0}
        batch_headers: list[Any] = []

        for tp_key, next_offset in tombstones:
            batch_offsets[tp_key] = max(batch_offsets.get(tp_key, -1), next_offset)

        for topic, tp_key, next_offset, exc, msg in poison_pills:
            stats["errors"] += 1
            batch_offsets[tp_key] = max(batch_offsets.get(tp_key, -1), next_offset)
            REDIS_DECODE_ERRORS.labels(topic=topic, error_type=type(exc).__name__).inc()
            logger.exception(
                "Poison-pill message skipped | topic=%s | partition=%s | offset=%s",
                topic,
                msg.partition(),
                msg.offset(),
                exc_info=exc,
            )

        for topic, tp_key, next_offset, redis_key, event_ts, event_seq, data, msg_headers in decoded_items:
            stats["consumed"] += 1
            batch_offsets[tp_key] = max(batch_offsets.get(tp_key, -1), next_offset)
            REDIS_MESSAGES_CONSUMED.labels(topic=topic).inc()
            if msg_headers:
                batch_headers.append(msg_headers)

            if topic == CDC_PRODUCT_CONFIG_TOPIC:
                pid = str(data["product_id"]).strip().upper()
                if data.get("_cdc_op") == "d":
                    self.product_configs.pop(pid, None)
                else:
                    self.product_configs[pid] = {
                        "product_id": pid,
                        "is_active": bool(data.get("is_active", True)),
                        "whale_threshold_usd": float(data.get("whale_threshold_usd") or 100000.0),
                        "updated_at": str(data.get("updated_at") or ""),
                    }
                data = dict(self.product_configs.get(pid, {"product_id": pid, "deleted": "true"}))
            elif topic == CDC_ALERT_RULES_TOPIC:
                pid = str(data["product_id"]).strip().upper()
                rule_id = str(data.get("rule_id") or "")
                rules_map = self.alert_rules.setdefault(pid, {})
                if data.get("_cdc_op") == "d":
                    rules_map.pop(rule_id, None)
                elif rule_id:
                    rules_map[rule_id] = {
                        "rule_id": rule_id,
                        "product_id": pid,
                        "condition_type": str(data.get("condition_type") or "").upper(),
                        "threshold": float(data.get("threshold") or 0.0),
                        "enabled": bool(data.get("enabled", True)),
                    }
                data = {"product_id": pid, "rules_json": json.dumps(list(rules_map.values()))}

            incoming_order = (event_ts, event_seq)
            pending_entry = pending_updates.get(redis_key)
            min_accepted_order = (
                (pending_entry[0], pending_entry[1])
                if pending_entry is not None
                else self.latest_order_cache.get(redis_key, (-1, -1))
            )

            if incoming_order <= min_accepted_order:
                stats["stale"] += 1
                REDIS_STALE_SKIPPED.labels(topic=topic, layer="memory").inc()
            else:
                if pending_entry is not None:
                    stats["stale"] += 1
                    REDIS_STALE_SKIPPED.labels(topic=pending_entry[2], layer="memory").inc()
                pending_updates[redis_key] = (event_ts, event_seq, topic, data)

            if topic == "trades.raw":
                self._evaluate_cdc_rules(data, event_ts, event_seq, pending_updates)

        self._batch_trace_headers = batch_headers
        return pending_updates, batch_offsets, stats

    def _evaluate_cdc_rules(
        self,
        trade: dict[str, Any],
        event_ts: int,
        event_seq: int,
        pending_updates: dict[str, tuple[int, int, str, dict[str, Any]]],
    ) -> None:
        """Evaluate CDC-synced product whale thresholds and custom alert rules on incoming trades."""
        pid = str(trade.get("product_id") or "").strip().upper()
        if not pid:
            return
        try:
            price = Decimal(str(trade.get("price")))
            quantity = Decimal(str(trade.get("quantity")))
        except (InvalidOperation, TypeError, ValueError):
            return
        trade_value = price * quantity

        prod_cfg = self.product_configs.get(pid)
        if prod_cfg and prod_cfg.get("is_active", True):
            threshold = Decimal(str(prod_cfg["whale_threshold_usd"]))
            if threshold > 0 and trade_value >= threshold:
                anom_key = f"market:{pid}:anomaly:latest"
                anom_payload = {
                    "trade_id": str(trade.get("trade_id") or ""),
                    "product_id": pid,
                    "trade_time": str(trade.get("trade_time") or ""),
                    "price": str(price),
                    "quantity": str(quantity),
                    "trade_value": str(trade_value),
                    "anomaly_type": "LARGE_TRADE_CDC",
                    "threshold": str(threshold),
                }
                existing_anom = pending_updates.get(anom_key)
                min_anom_order = (
                    (existing_anom[0], existing_anom[1])
                    if existing_anom is not None
                    else self.latest_order_cache.get(anom_key, (-1, -1))
                )
                if (event_ts, event_seq) > min_anom_order:
                    pending_updates[anom_key] = (event_ts, event_seq, "trades_anomalies_sink", anom_payload)

        for rule in self.alert_rules.get(pid, {}).values():
            if not rule.get("enabled", True):
                continue
            cond = rule.get("condition_type")
            rule_thresh = Decimal(str(rule.get("threshold") or 0))
            matched = (
                (cond == "PRICE_ABOVE" and price >= rule_thresh)
                or (cond == "PRICE_BELOW" and price <= rule_thresh)
                or (cond == "TRADE_VALUE_ABOVE" and trade_value >= rule_thresh)
            )
            if matched:
                alert_key = f"market:{pid}:alert:latest"
                alert_payload = {
                    "rule_id": str(rule["rule_id"]),
                    "product_id": pid,
                    "condition_type": str(cond),
                    "threshold": str(rule_thresh),
                    "price": str(price),
                    "trade_value": str(trade_value),
                    "trade_id": str(trade.get("trade_id") or ""),
                    "trade_time": str(trade.get("trade_time") or ""),
                }
                existing_alert = pending_updates.get(alert_key)
                min_alert_order = (
                    (existing_alert[0], existing_alert[1])
                    if existing_alert is not None
                    else self.latest_order_cache.get(alert_key, (-1, -1))
                )
                if (event_ts, event_seq) > min_alert_order:
                    pending_updates[alert_key] = (event_ts, event_seq, "cdc.alert", alert_payload)

    def flush_pending(
        self, pending_updates: dict[str, tuple[int, int, str, dict[str, Any]]]
    ) -> tuple[int, int]:
        """Write coalesced updates to Redis in a single non-transactional pipeline."""
        if not pending_updates:
            self._batch_trace_headers = []
            return 0, 0

        items = list(pending_updates.items())
        started_at = time.perf_counter()
        with start_linked_consumer_span(
            self._tracer,
            "redis.flush_batch",
            batch_headers=self._batch_trace_headers or None,
            attributes={"redis.pipeline_keys": len(items)},
        ):
            pipe = self.redis_client.pipeline(transaction=False)
            for redis_key, (event_ts, event_seq, _topic, data) in items:
                self._update_script(
                    keys=[redis_key],
                    args=build_lua_args(
                        data,
                        event_ts,
                        event_seq=event_seq,
                        ttl_seconds=self.key_ttl_seconds,
                    ),
                    client=pipe,
                )

            results = pipe.execute()
        self._batch_trace_headers = []
        REDIS_FLUSH_DURATION.observe(time.perf_counter() - started_at)

        written = 0
        redis_stale = 0
        debug_enabled = logger.isEnabledFor(logging.DEBUG)

        for (redis_key, (event_ts, event_seq, topic, data)), result in zip(items, results):
            if isinstance(result, (list, tuple)) and len(result) >= 2:
                updated_flag = int(result[0])
                confirmed_ts = int(result[1])
                confirmed_seq = int(result[2]) if len(result) >= 3 else event_seq
            else:
                updated_flag = int(bool(result))
                confirmed_ts = event_ts
                confirmed_seq = event_seq

            confirmed_order = (confirmed_ts, confirmed_seq)
            prev_cached = self.latest_order_cache.get(redis_key, (-1, -1))
            if confirmed_order > prev_cached:
                self.latest_order_cache[redis_key] = confirmed_order

            product_id = str(data.get("product_id") or "unknown")
            REDIS_LAST_EVENT_TIMESTAMP.labels(topic=topic, product_id=product_id).set(confirmed_ts / 1000.0)

            if updated_flag:
                written += 1
                REDIS_WRITES.labels(topic=topic).inc()
                if debug_enabled:
                    logger.debug("Redis updated | key=%s | event_ts=%s | seq=%s", redis_key, event_ts, event_seq)
            else:
                redis_stale += 1
                REDIS_STALE_SKIPPED.labels(topic=topic, layer="redis").inc()
                if debug_enabled:
                    logger.debug(
                        "Skipped stale event | key=%s | event_ts=%s | redis_ts=%s",
                        redis_key,
                        event_ts,
                        confirmed_ts,
                    )

        REDIS_TRACKED_KEYS.set(len(self.latest_order_cache))
        return written, redis_stale

    def _flush_with_retry(
        self,
        pending_updates: dict[str, tuple[int, int, str, dict[str, Any]]],
        stop_event: threading.Event,
    ) -> tuple[int, int] | None:
        delay = 0.1
        while True:
            try:
                return self.flush_pending(pending_updates)
            except redis.RedisError as exc:
                REDIS_FLUSH_RETRIES.inc()
                if stop_event.is_set():
                    logger.warning("Stopping Redis flush retry during shutdown: %s", exc)
                    return None
                logger.warning(
                    "Redis pipeline flush failed (%s); retrying in %.1fs",
                    exc,
                    delay,
                )
                if stop_event.wait(delay):
                    return None
                delay = min(delay * 2.0, 5.0)

    @staticmethod
    def store_batch_offsets(
        consumer: Consumer,
        batch_offsets: dict[tuple[str, int], int],
        assigned_partitions: set[tuple[str, int]] | None,
    ) -> None:
        """Mark offsets from a flushed batch as ready for librdkafka auto-commit."""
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
                logger.warning("Failed to store offsets after batch flush (rebalance in progress?): %s", exc)

    def _record_stats(self, consumed: int, written: int, stale: int, errors: int) -> None:
        self._period_consumed += consumed
        self._period_written += written
        self._period_stale += stale
        self._period_errors += errors

    def _maybe_log_summary(self, force: bool = False) -> None:
        now = time.monotonic()
        elapsed = now - self._period_start
        if not force and elapsed < self.log_interval:
            return

        if self._period_consumed > 0 or self._period_errors > 0:
            rate = self._period_consumed / elapsed if elapsed > 0 else 0.0
            logger.info(
                "Throughput summary | consumed=%d | redis_writes=%d | skipped_stale=%d | errors=%d | rate=%.1f msg/s | tracked_keys=%d",
                self._period_consumed,
                self._period_written,
                self._period_stale,
                self._period_errors,
                rate,
                len(self.latest_order_cache),
            )

        self._period_start = now
        self._period_consumed = 0
        self._period_written = 0
        self._period_stale = 0
        self._period_errors = 0

    def run(
        self,
        consumer: Consumer,
        stop_event: threading.Event,
        assigned_partitions: set[tuple[str, int]],
    ) -> None:
        """Continuously consume Kafka batches, coalesce per key, and pipeline to Redis."""
        while not stop_event.is_set():
            msgs = consumer.consume(num_messages=self.batch_size, timeout=self.poll_timeout)
            if not msgs:
                self._maybe_log_summary(force=False)
                continue

            decode_delay = 0.5
            decoded = None
            while not stop_event.is_set():
                try:
                    decoded = self.coalesce_batch(msgs)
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
            pending_updates, batch_offsets, stats = decoded

            if pending_updates:
                flushed = self._flush_with_retry(pending_updates, stop_event)
                if flushed is None:
                    break
                written, redis_stale = flushed
            else:
                written, redis_stale = 0, 0

            self.store_batch_offsets(consumer, batch_offsets, assigned_partitions)
            self._record_stats(
                consumed=stats["consumed"],
                written=written,
                stale=stats["stale"] + redis_stale,
                errors=stats["errors"],
            )
            self._maybe_log_summary(force=False)

        self._maybe_log_summary(force=True)


def create_redis_client() -> redis.Redis:
    """Create a Redis client configured with timeouts and keepalive."""
    return redis.Redis(**REDIS_CONFIG)


def create_kafka_consumer(assigned_partitions: set[tuple[str, int]]) -> Consumer:
    """Create and subscribe a Kafka consumer using background async offset commits."""
    consumer_config = {
        **KAFKA_CONFIG,
        "group.id": CONSUMER_GROUP_ID,
        "auto.offset.reset": CONSUMER_AUTO_OFFSET_RESET,
        "enable.auto.commit": True,
        "auto.commit.interval.ms": CONSUMER_AUTO_COMMIT_INTERVAL_MS,
        "enable.auto.offset.store": False,
        "fetch.min.bytes": 1,
        "fetch.wait.max.ms": 20,
        "queued.min.messages": 100000,
        "queued.max.messages.kbytes": 65536,
        "max.partition.fetch.bytes": 2097152,
        "max.poll.interval.ms": 300000,
    }
    consumer = Consumer(consumer_config)

    def on_assign(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            assigned_partitions.add((tp.topic, tp.partition))
        logger.info(
            "Partitions assigned: %s",
            [(tp.topic, tp.partition) for tp in partitions],
        )

    def on_revoke(c: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            assigned_partitions.discard((tp.topic, tp.partition))
        try:
            commit_stored_offsets(c)
        except Exception:
            logger.exception("Failed to commit stored offsets during partition revoke")
        logger.info(
            "Partitions revoked: %s",
            [(tp.topic, tp.partition) for tp in partitions],
        )

    consumer.subscribe(KAFKA_TOPICS, on_assign=on_assign, on_revoke=on_revoke)
    return consumer


def main() -> None:
    stop_event = threading.Event()

    def shutdown_handler(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    start_metrics_server(port=REDIS_METRICS_PORT)

    redis_client = create_redis_client()
    schema_registry_client = SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)
    decoder = FastAvroDecoder(schema_registry_client, stop_event=stop_event)

    assigned_partitions: set[tuple[str, int]] = set()
    consumer = create_kafka_consumer(assigned_partitions)

    processor = MarketStateConsumer(
        redis_client=redis_client,
        decoder=decoder,
    )

    try:
        if not wait_for_redis(redis_client, stop_event):
            logger.info("Shutdown requested before Redis became available.")
            return

        REDIS_CONSUMER_UP.set(1)
        logger.info(
            "Redis connection successful | host=%s | batch_size=%d | poll_timeout=%.3fs | commit_interval_ms=%d",
            REDIS_CONFIG["host"],
            processor.batch_size,
            processor.poll_timeout,
            CONSUMER_AUTO_COMMIT_INTERVAL_MS,
        )
        logger.info("Subscribed to topics: %s", KAFKA_TOPICS)
        processor.run(consumer, stop_event, assigned_partitions)
    except Exception:
        logger.exception("Consumer failed")
    finally:
        REDIS_CONSUMER_UP.set(0)
        try:
            commit_stored_offsets(consumer)
        except Exception:
            logger.exception("Failed to commit stored offsets during shutdown")
        finally:
            consumer.close()
            redis_client.close()
            shutdown_tracing()
            logger.info("Kafka consumer and Redis client closed")


if __name__ == "__main__":
    main()
