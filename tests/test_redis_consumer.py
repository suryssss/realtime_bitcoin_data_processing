import io
import json
import struct
import threading
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import fastavro
import redis
import requests
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from confluent_kafka.schema_registry import Schema
from confluent_kafka.schema_registry.error import SchemaRegistryError

from processing.redis.consumer import (
    FastAvroDecoder,
    MarketStateConsumer,
    TransientDecoderError,
    build_lua_args,
    commit_stored_offsets,
    get_event_sequence,
    get_event_timestamp,
    get_redis_key,
    wait_for_redis,
)
from processing.redis.reader import MarketStateReader


def _encode_confluent_avro(schema_dict: dict, schema_id: int, record: dict) -> bytes:
    parsed = fastavro.parse_schema(schema_dict)
    buf = io.BytesIO()
    buf.write(b"\x00")
    buf.write(struct.pack(">I", schema_id))
    fastavro.schemaless_writer(buf, parsed, record)
    return buf.getvalue()


def _make_kafka_msg(topic: str, partition: int, offset: int, value: bytes | None, err=None):
    msg = MagicMock()
    msg.topic.return_value = topic
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    msg.value.return_value = value
    msg.error.return_value = err
    return msg


class _FakePipeline:
    def __init__(self, store: dict[str, dict[str, str]], ttls: dict[str, int] | None = None):
        self._store = store
        self._ttls = ttls if ttls is not None else {}
        self._ops = []

    def evalsha(self, _sha, _numkeys, *args):
        key = args[0]
        incoming_ts = int(args[1])
        incoming_seq = int(args[2])
        ttl = int(args[3])
        flat_fields = args[4:]
        self._ops.append((key, incoming_ts, incoming_seq, ttl, flat_fields))
        return self

    def execute(self):
        results = []
        for key, incoming_ts, incoming_seq, ttl, flat_fields in self._ops:
            current = self._store.get(key)
            if current is not None and "_event_timestamp" in current:
                existing_ts = int(current["_event_timestamp"])
                existing_seq = int(current.get("_event_seq", 0))
                if existing_ts > incoming_ts or (existing_ts == incoming_ts and existing_seq >= incoming_seq):
                    results.append([0, str(existing_ts), str(existing_seq)])
                    continue
            new_hash = {}
            for i in range(0, len(flat_fields), 2):
                new_hash[str(flat_fields[i])] = str(flat_fields[i + 1])
            self._store[key] = new_hash
            if ttl > 0:
                self._ttls[key] = ttl
            results.append([1, str(incoming_ts), str(incoming_seq)])
        self._ops.clear()
        return results


class _FakeRedis:
    def __init__(self, initial_store: dict[str, dict[str, str]] | None = None):
        self.store = initial_store if initial_store is not None else {}
        self.ttls: dict[str, int] = {}
        self.pipeline_calls = 0

    def register_script(self, _script_text: str):
        script_obj = MagicMock()

        def _run(keys=None, args=None, client=None):
            return client.evalsha("fake_sha", len(keys or []), *(keys or []), *(args or []))

        script_obj.side_effect = _run
        return script_obj

    def pipeline(self, transaction: bool = False):
        self.pipeline_calls += 1
        return _FakePipeline(self.store, self.ttls)


class TestOptimizedRedisConsumer(unittest.TestCase):
    def setUp(self):
        with open("schemas/trade.avsc", "r", encoding="utf-8") as fh:
            self.trade_schema = json.load(fh)
        with open("schemas/candles_1m.avsc", "r", encoding="utf-8") as fh:
            self.candle_schema = json.load(fh)

    def test_get_redis_key_and_timestamp(self):
        self.assertEqual(
            get_redis_key("trades.raw", {"product_id": "BTC-USD"}),
            "market:BTC-USD:latest",
        )
        self.assertEqual(
            get_redis_key("candles.1m", {"product_id": "ETH-USD"}),
            "market:ETH-USD:candle:1m",
        )
        self.assertEqual(
            get_redis_key("vwap.5m", {"product_id": "SOL-USD"}),
            "market:SOL-USD:vwap:5m",
        )
        self.assertEqual(
            get_redis_key("trades_anomalies_sink", {"product_id": "BTC-USD"}),
            "market:BTC-USD:anomaly:latest",
        )

        ts = get_event_timestamp("trades.raw", {"trade_time": "2026-12-03T10:00:00.123Z"})
        self.assertEqual(ts, 1796292000123)

        dt = datetime(2026, 12, 3, 10, 5, 0, tzinfo=timezone.utc)
        self.assertEqual(
            get_event_timestamp("candles.1m", {"window_end": dt}),
            int(dt.timestamp() * 1000),
        )
        self.assertEqual(get_event_sequence("trades.raw", {"trade_id": "42"}), 42)
        self.assertEqual(get_event_sequence("candles.1m", {"product_id": "BTC-USD"}), 0)
        self.assertEqual(get_event_sequence("candles.1m", {"product_id": "BTC-USD", "trade_count": 17}), 17)
        self.assertEqual(get_event_sequence("vwap.5m", {"product_id": "BTC-USD", "trade_count": 99}), 99)

    def test_fast_avro_decoder_caches_schema_by_id(self):
        sr_client = MagicMock()
        sr_client.get_schema.return_value = Schema(json.dumps(self.trade_schema), "AVRO")
        decoder = FastAvroDecoder(sr_client)

        payload = _encode_confluent_avro(
            self.trade_schema,
            42,
            {
                "trade_id": "101",
                "product_id": "BTC-USD",
                "price": "65000.50",
                "quantity": "0.25",
                "side": "BUY",
                "trade_time": "2026-12-03T10:00:00.500Z",
                "exchange": "COINBASE",
            },
        )

        decoded_1 = decoder.decode(payload, "trades.raw")
        decoded_2 = decoder.decode(payload, "trades.raw")
        self.assertEqual(decoded_1["product_id"], "BTC-USD")
        self.assertEqual(decoded_1, decoded_2)
        sr_client.get_schema.assert_called_once_with(42)

    def test_coalesce_batch_picks_newest_per_key_and_pipelines_once(self):
        sr_client = MagicMock()

        def _get_schema(schema_id):
            if schema_id == 1:
                return Schema(json.dumps(self.trade_schema), "AVRO")
            return Schema(json.dumps(self.candle_schema), "AVRO")

        sr_client.get_schema.side_effect = _get_schema
        decoder = FastAvroDecoder(sr_client)
        fake_redis = _FakeRedis()
        processor = MarketStateConsumer(redis_client=fake_redis, decoder=decoder, key_ttl_seconds=3600)

        # Simulate Coinbase newest-first burst + same-ms higher trade_id + exact duplicate + candle
        trades = [
            ("BTC-USD", "10", "2026-12-03T10:00:00.406Z", "95000.0"),
            ("BTC-USD", "9", "2026-12-03T10:00:00.404Z", "94999.0"),
            ("BTC-USD", "8", "2026-12-03T10:00:00.404Z", "94998.0"),
            ("BTC-USD", "11", "2026-12-03T10:00:00.454Z", "95010.0"),
            ("BTC-USD", "12", "2026-12-03T10:00:00.454Z", "95012.0"),
            ("BTC-USD", "12", "2026-12-03T10:00:00.454Z", "95012.0"),
            ("SOL-USD", "20", "2026-12-03T10:00:00.500Z", "220.5"),
        ]
        msgs = []
        for idx, (prod, tid, ttime, price) in enumerate(trades):
            raw = _encode_confluent_avro(
                self.trade_schema,
                1,
                {
                    "trade_id": tid,
                    "product_id": prod,
                    "price": price,
                    "quantity": "0.1",
                    "side": "BUY",
                    "trade_time": ttime,
                    "exchange": "COINBASE",
                },
            )
            msgs.append(_make_kafka_msg("trades.raw", 2, 100 + idx, raw))

        candle_end = datetime(2026, 12, 3, 10, 1, 0, tzinfo=timezone.utc)
        candle_raw = _encode_confluent_avro(
            self.candle_schema,
            2,
            {
                "product_id": "BTC-USD",
                "window_start": datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc),
                "window_end": candle_end,
                "open_price": Decimal("95000.00000000"),
                "high_price": Decimal("95020.00000000"),
                "low_price": Decimal("94990.00000000"),
                "close_price": Decimal("95012.00000000"),
                "volume": Decimal("12.345000000000"),
                "trade_count": 50,
            },
        )
        msgs.append(_make_kafka_msg("candles.1m", 0, 5, candle_raw))
        # Include tombstone and poison pill
        msgs.append(_make_kafka_msg("trades.raw", 0, 10, None))
        msgs.append(_make_kafka_msg("trades.raw", 0, 11, b"bad-payload"))

        pending, offsets, stats = processor.coalesce_batch(msgs)
        self.assertEqual(set(pending.keys()), {
            "market:BTC-USD:latest",
            "market:SOL-USD:latest",
            "market:BTC-USD:candle:1m",
        })
        self.assertEqual(pending["market:BTC-USD:latest"][3]["trade_id"], "12")
        self.assertEqual(stats["consumed"], 8)
        self.assertEqual(stats["stale"], 5)
        self.assertEqual(stats["errors"], 1)
        self.assertEqual(offsets[("trades.raw", 2)], 107)
        self.assertEqual(offsets[("candles.1m", 0)], 6)
        self.assertEqual(offsets[("trades.raw", 0)], 12)

        written, redis_stale = processor.flush_pending(pending)
        self.assertEqual(written, 3)
        self.assertEqual(redis_stale, 0)
        self.assertEqual(fake_redis.pipeline_calls, 1)
        self.assertEqual(fake_redis.store["market:BTC-USD:latest"]["price"], "95012.0")
        self.assertEqual(fake_redis.store["market:BTC-USD:candle:1m"]["trade_count"], "50")
        self.assertEqual(fake_redis.ttls["market:BTC-USD:latest"], 3600)

    def test_warm_cache_from_existing_redis_skips_subsequent_stale_batches(self):
        sr_client = MagicMock()
        sr_client.get_schema.return_value = Schema(json.dumps(self.trade_schema), "AVRO")
        decoder = FastAvroDecoder(sr_client)

        newer_ts = get_event_timestamp("trades.raw", {"trade_time": "2026-12-03T10:00:05.000Z"})
        fake_redis = _FakeRedis(
            initial_store={
                "market:BTC-USD:latest": {
                    "_event_timestamp": str(newer_ts),
                    "_event_seq": "10",
                    "price": "96000.0",
                }
            }
        )
        processor = MarketStateConsumer(redis_client=fake_redis, decoder=decoder)

        older_raw = _encode_confluent_avro(
            self.trade_schema,
            1,
            {
                "trade_id": "1",
                "product_id": "BTC-USD",
                "price": "94000.0",
                "quantity": "0.1",
                "side": "SELL",
                "trade_time": "2026-12-03T10:00:01.000Z",
                "exchange": "COINBASE",
            },
        )
        pending_1, _, _ = processor.coalesce_batch([_make_kafka_msg("trades.raw", 2, 1, older_raw)])
        written, redis_stale = processor.flush_pending(pending_1)
        self.assertEqual((written, redis_stale), (0, 1))
        self.assertEqual(processor.latest_ts_cache["market:BTC-USD:latest"], newer_ts)
        self.assertEqual(fake_redis.pipeline_calls, 1)

        # Next stale batch should skip in memory without touching Redis at all
        pending_2, _, stats_2 = processor.coalesce_batch([_make_kafka_msg("trades.raw", 2, 2, older_raw)])
        self.assertEqual(pending_2, {})
        self.assertEqual(stats_2["stale"], 1)
        self.assertEqual(fake_redis.pipeline_calls, 1)

    def test_transient_schema_registry_error_does_not_advance_offsets(self):
        sr_client = MagicMock()
        sr_client.get_schema.side_effect = requests.ConnectionError("Schema Registry unreachable")
        stop_event = threading.Event()
        decoder = FastAvroDecoder(sr_client, stop_event=stop_event)

        fake_redis = _FakeRedis()
        processor = MarketStateConsumer(redis_client=fake_redis, decoder=decoder)

        raw = _encode_confluent_avro(
            self.trade_schema,
            99,
            {
                "trade_id": "55",
                "product_id": "ETH-USD",
                "price": "3500.0",
                "quantity": "1.0",
                "side": "BUY",
                "trade_time": "2026-12-03T10:00:02.000Z",
                "exchange": "COINBASE",
            },
        )
        msg = _make_kafka_msg("trades.raw", 0, 77, raw)

        with patch("processing.redis.consumer.time.sleep", return_value=None):
            with self.assertRaises(TransientDecoderError):
                processor.coalesce_batch([msg])

        # Verify run() aborts the batch without calling store_offsets
        kafka_consumer = MagicMock()
        consume_calls = {"count": 0}

        def consume_sequence(**_kwargs):
            consume_calls["count"] += 1
            if consume_calls["count"] == 1:
                return [msg]
            stop_event.set()
            return []

        kafka_consumer.consume.side_effect = consume_sequence
        with patch.object(stop_event, "wait", side_effect=lambda _t: stop_event.set() or True):
            processor.run(kafka_consumer, stop_event, {("trades.raw", 0)})

        kafka_consumer.store_offsets.assert_not_called()

    def test_missing_schema_id_404_skips_as_poison_pill(self):
        sr_client = MagicMock()
        sr_client.get_schema.side_effect = SchemaRegistryError(404, 40403, "Schema not found")
        decoder = FastAvroDecoder(sr_client)
        fake_redis = _FakeRedis()
        processor = MarketStateConsumer(redis_client=fake_redis, decoder=decoder)

        raw = _encode_confluent_avro(
            self.trade_schema,
            999999,
            {
                "trade_id": "55",
                "product_id": "ETH-USD",
                "price": "3500.0",
                "quantity": "1.0",
                "side": "BUY",
                "trade_time": "2026-12-03T10:00:02.000Z",
                "exchange": "COINBASE",
            },
        )
        pending, offsets, stats = processor.coalesce_batch([_make_kafka_msg("trades.raw", 0, 12, raw)])
        self.assertEqual(pending, {})
        self.assertEqual(stats["errors"], 1)
        self.assertEqual(offsets[("trades.raw", 0)], 13)

    def test_run_retries_redis_error_before_storing_offsets(self):
        sr_client = MagicMock()
        sr_client.get_schema.return_value = Schema(json.dumps(self.trade_schema), "AVRO")
        decoder = FastAvroDecoder(sr_client)

        fake_redis = _FakeRedis()
        attempts = {"count": 0}
        real_pipeline = fake_redis.pipeline

        def flaky_pipeline(transaction=False):
            attempts["count"] += 1
            if attempts["count"] == 1:
                bad_pipe = MagicMock()
                bad_pipe.execute.side_effect = redis.ConnectionError("Redis temporarily unavailable")
                return bad_pipe
            return real_pipeline(transaction=transaction)

        fake_redis.pipeline = flaky_pipeline
        processor = MarketStateConsumer(redis_client=fake_redis, decoder=decoder)

        raw = _encode_confluent_avro(
            self.trade_schema,
            1,
            {
                "trade_id": "55",
                "product_id": "ETH-USD",
                "price": "3500.0",
                "quantity": "1.0",
                "side": "BUY",
                "trade_time": "2026-12-03T10:00:02.000Z",
                "exchange": "COINBASE",
            },
        )
        msg = _make_kafka_msg("trades.raw", 0, 77, raw)

        stop_event = threading.Event()
        kafka_consumer = MagicMock()
        consume_calls = {"count": 0}

        def consume_sequence(**_kwargs):
            consume_calls["count"] += 1
            if consume_calls["count"] == 1:
                return [msg]
            stop_event.set()
            return []

        kafka_consumer.consume.side_effect = consume_sequence

        processor.run(kafka_consumer, stop_event, {("trades.raw", 0)})

        self.assertEqual(attempts["count"], 2)
        kafka_consumer.store_offsets.assert_called_once_with(
            offsets=[TopicPartition("trades.raw", 0, 78)]
        )
        self.assertEqual(fake_redis.store["market:ETH-USD:latest"]["price"], "3500.0")

    def test_build_lua_args_puts_header_and_metadata_correctly(self):
        args = build_lua_args(
            {"product_id": "BTC-USD", "_event_timestamp": "old", "_event_seq": "old", "price": "100"},
            123456,
            event_seq=77,
            ttl_seconds=60,
        )
        self.assertEqual(
            args,
            ["123456", "77", "60", "product_id", "BTC-USD", "price", "100", "_event_timestamp", "123456", "_event_seq", "77"],
        )

    def test_wait_for_redis_retries_and_succeeds(self):
        mock_redis = MagicMock()
        mock_redis.ping.side_effect = [redis.ConnectionError("booting"), True]
        stop_event = threading.Event()

        with patch.object(stop_event, "wait", return_value=False):
            self.assertTrue(wait_for_redis(mock_redis, stop_event))
        self.assertEqual(mock_redis.ping.call_count, 2)

    def test_commit_stored_offsets_ignores_no_offset_error(self):
        mock_consumer = MagicMock()
        err = MagicMock(spec=KafkaError)
        err.code.return_value = KafkaError._NO_OFFSET
        mock_consumer.commit.side_effect = KafkaException(err)

        commit_stored_offsets(mock_consumer)

    def test_market_state_reader_snapshot(self):
        mock_redis = MagicMock()
        mock_pipe = MagicMock()
        mock_pipe.execute.return_value = [
            {"price": "95000.0", "_event_timestamp": "1796292000000"},
            {"close_price": "95000.0"},
            {},
            {},
        ]
        mock_redis.pipeline.return_value = mock_pipe

        reader = MarketStateReader(redis_client=mock_redis)
        snap = reader.get_product_snapshot("btc-usd")
        self.assertEqual(snap["product_id"], "BTC-USD")
        self.assertEqual(snap["latest_trade"]["price"], "95000.0")
        self.assertIn("_age_ms", snap["latest_trade"])
        self.assertIsNone(snap["vwap_5m"])
        self.assertIsNone(snap["latest_anomaly"])

    def test_transient_schema_registry_error_retries_same_batch_without_skipping(self):
        sr_client = MagicMock()
        sr_client.get_schema.side_effect = [
            requests.ConnectionError("sr blip 1"),
            requests.ConnectionError("sr blip 2"),
            requests.ConnectionError("sr blip 3"),
            requests.ConnectionError("sr blip 4"),
            Schema(json.dumps(self.trade_schema), "AVRO"),
        ]
        stop_event = threading.Event()
        decoder = FastAvroDecoder(sr_client, stop_event=stop_event)
        fake_redis = _FakeRedis()
        processor = MarketStateConsumer(redis_client=fake_redis, decoder=decoder)

        raw = _encode_confluent_avro(
            self.trade_schema,
            1,
            {
                "trade_id": "88",
                "product_id": "BTC-USD",
                "price": "97000.0",
                "quantity": "0.5",
                "side": "BUY",
                "trade_time": "2026-12-03T10:00:02.000Z",
                "exchange": "COINBASE",
            },
        )
        msg = _make_kafka_msg("trades.raw", 0, 50, raw)
        kafka_consumer = MagicMock()
        calls = {"n": 0}

        def consume_once(**_kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return [msg]
            stop_event.set()
            return []

        kafka_consumer.consume.side_effect = consume_once
        with patch.object(stop_event, "wait", return_value=False):
            processor.run(kafka_consumer, stop_event, {("trades.raw", 0)})

        self.assertEqual(fake_redis.store["market:BTC-USD:latest"]["price"], "97000.0")
        kafka_consumer.store_offsets.assert_called_once_with(
            offsets=[TopicPartition("trades.raw", 0, 51)]
        )

    def test_cdc_events_update_thresholds_and_trigger_dynamic_anomalies_and_alerts(self):
        sr_client = MagicMock()
        sr_client.get_schema.return_value = Schema(json.dumps(self.trade_schema), "AVRO")
        decoder = FastAvroDecoder(sr_client)
        fake_redis = _FakeRedis()
        processor = MarketStateConsumer(redis_client=fake_redis, decoder=decoder)

        cfg_payload = json.dumps({
            "payload": {
                "op": "u",
                "ts_ms": 1796292000100,
                "after": {
                    "product_id": "BTC-USD",
                    "is_active": True,
                    "whale_threshold_usd": 50000.0,
                    "updated_at": "2026-12-03T10:00:00Z",
                },
            }
        }).encode("utf-8")
        rule_payload = json.dumps({
            "payload": {
                "op": "c",
                "ts_ms": 1796292000150,
                "after": {
                    "rule_id": 7,
                    "product_id": "BTC-USD",
                    "condition_type": "PRICE_ABOVE",
                    "threshold": 95000.0,
                    "enabled": True,
                },
            }
        }).encode("utf-8")
        trade_raw = _encode_confluent_avro(
            self.trade_schema,
            1,
            {
                "trade_id": "901",
                "product_id": "BTC-USD",
                "price": "96000.0",
                "quantity": "0.6",
                "side": "BUY",
                "trade_time": "2026-12-03T10:00:05.000Z",
                "exchange": "COINBASE",
            },
        )
        msgs = [
            _make_kafka_msg("cdc.marketpulse.public.product_configs", 0, 1, cfg_payload),
            _make_kafka_msg("cdc.marketpulse.public.alert_rules", 0, 1, rule_payload),
            _make_kafka_msg("trades.raw", 0, 10, trade_raw),
        ]

        pending, offsets, stats = processor.coalesce_batch(msgs)
        self.assertEqual(stats["consumed"], 3)
        self.assertIn("config:product:BTC-USD", pending)
        self.assertIn("config:alerts:BTC-USD", pending)
        self.assertIn("market:BTC-USD:anomaly:latest", pending)
        self.assertIn("market:BTC-USD:alert:latest", pending)

        written, _ = processor.flush_pending(pending)
        self.assertEqual(written, 5)
        self.assertEqual(fake_redis.store["market:BTC-USD:anomaly:latest"]["anomaly_type"], "LARGE_TRADE_CDC")
        self.assertEqual(fake_redis.store["market:BTC-USD:alert:latest"]["rule_id"], "7")
        self.assertEqual(offsets[("cdc.marketpulse.public.alert_rules", 0)], 2)

        # Verify MarketStateReader.get_cdc_state reads CDC product config, rules, and latest alert
        mock_redis = MagicMock()
        mock_pipe = MagicMock()
        mock_pipe.execute.return_value = [
            fake_redis.store["config:product:BTC-USD"],
            fake_redis.store["config:alerts:BTC-USD"],
            fake_redis.store["market:BTC-USD:alert:latest"],
        ]
        mock_redis.pipeline.return_value = mock_pipe
        cdc_state = MarketStateReader(redis_client=mock_redis).get_cdc_state("btc-usd")
        self.assertEqual(cdc_state["product_id"], "BTC-USD")
        self.assertEqual(cdc_state["alert_rules"][0]["rule_id"], "7")
        self.assertEqual(cdc_state["latest_alert"]["condition_type"], "PRICE_ABOVE")


if __name__ == "__main__":
    unittest.main()
