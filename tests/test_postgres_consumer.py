import io
import json
import struct
import threading
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import fastavro
import psycopg
from confluent_kafka import TopicPartition
from confluent_kafka.schema_registry import Schema

from processing.common.kafka_avro import FastAvroDecoder, TransientDecoderError
from processing.postgres.config import get_analytics_dsn
from processing.postgres.consumer import (
    PostgresSinkConsumer,
    normalize_record,
    wait_for_postgres,
)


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


class TestPostgresSinkConsumer(unittest.TestCase):
    def setUp(self):
        with open("schemas/candles_1m.avsc", "r", encoding="utf-8") as fh:
            self.candle_schema = json.load(fh)
        with open("schemas/vwap_5m.avsc", "r", encoding="utf-8") as fh:
            self.vwap_schema = json.load(fh)
        with open("schemas/trades_anomalies.avsc", "r", encoding="utf-8") as fh:
            self.anomaly_schema = json.load(fh)

    def test_get_analytics_dsn_prefers_neon_url(self):
        import os
        from unittest.mock import patch

        with patch.dict(
            os.environ,
            {"NEON_DATABASE_URL": "postgresql://u:p@ep-test.neon.tech/db?sslmode=require"},
            clear=False,
        ):
            self.assertEqual(
                get_analytics_dsn(),
                "postgresql://u:p@ep-test.neon.tech/db?sslmode=require",
            )

    def test_normalize_record_for_all_topics(self):
        t0 = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)
        t1 = datetime(2026, 12, 3, 10, 1, 0, tzinfo=timezone.utc)

        table, pk, row = normalize_record(
            "candles.1m",
            {
                "product_id": "BTC-USD",
                "window_start": t0,
                "window_end": t1,
                "open_price": Decimal("95000.00"),
                "high_price": Decimal("95100.00"),
                "low_price": Decimal("94900.00"),
                "close_price": Decimal("95050.00"),
                "volume": Decimal("1.5"),
                "trade_count": 12,
            },
        )
        self.assertEqual(table, "candles_1m")
        self.assertEqual(pk, ("BTC-USD", t0))
        self.assertEqual(row["close_price"], Decimal("95050.00"))

        table_a, pk_a, row_a = normalize_record(
            "trades_anomalies_sink",
            {
                "trade_id": "9001",
                "product_id": "BTC-USD",
                "trade_time": "2026-12-03T10:00:05.123Z",
                "price": Decimal("95000.00"),
                "quantity": Decimal("2.0"),
                "trade_value": Decimal("190000.00"),
                "anomaly_type": "LARGE_TRADE",
                "threshold": Decimal("100000.00"),
            },
        )
        self.assertEqual(table_a, "anomalies")
        self.assertEqual(pk_a, ("BTC-USD", "9001"))
        self.assertEqual(row_a["trade_value"], Decimal("190000.00"))

    def test_prepare_batch_and_flush_executes_upserts(self):
        sr_client = MagicMock()

        def _get_schema(sid):
            if sid == 2:
                return Schema(json.dumps(self.candle_schema), "AVRO")
            return Schema(json.dumps(self.vwap_schema), "AVRO")

        sr_client.get_schema.side_effect = _get_schema
        decoder = FastAvroDecoder(sr_client)

        mock_cur = MagicMock()
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        sink = PostgresSinkConsumer(
            dsn="postgresql://fake/db",
            decoder=decoder,
            conn_factory=lambda _dsn: mock_conn,
        )

        w0 = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)
        w1 = datetime(2026, 12, 3, 10, 1, 0, tzinfo=timezone.utc)
        c1 = _encode_confluent_avro(
            self.candle_schema,
            2,
            {
                "product_id": "BTC-USD",
                "window_start": w0,
                "window_end": w1,
                "open_price": Decimal("95000.00000000"),
                "high_price": Decimal("95050.00000000"),
                "low_price": Decimal("94950.00000000"),
                "close_price": Decimal("95020.00000000"),
                "volume": Decimal("2.500000000000"),
                "trade_count": 10,
            },
        )
        v1 = _encode_confluent_avro(
            self.vwap_schema,
            3,
            {
                "product_id": "BTC-USD",
                "window_start": w0,
                "window_end": datetime(2026, 12, 3, 10, 5, 0, tzinfo=timezone.utc),
                "vwap": Decimal("95010.00000000"),
                "total_volume": Decimal("10.000000000000"),
                "trade_count": 40,
            },
        )
        msgs = [
            _make_kafka_msg("candles.1m", 0, 1, c1),
            _make_kafka_msg("candles.1m", 0, 2, c1),  # duplicate PK in same batch collapses
            _make_kafka_msg("vwap.5m", 0, 5, v1),
            _make_kafka_msg("candles.1m", 0, 3, b"corrupt-payload"),
        ]

        batches, offsets, stats = sink.prepare_batch(msgs)
        self.assertEqual(len(batches["candles_1m"]), 1)
        self.assertEqual(len(batches["vwap_5m"]), 1)
        self.assertEqual(stats["consumed"], 3)
        self.assertEqual(stats["errors"], 1)
        self.assertEqual(offsets[("candles.1m", 0)], 4)
        self.assertEqual(offsets[("vwap.5m", 0)], 6)

        written = sink.flush_batch(batches)
        self.assertEqual(written, 2)
        self.assertEqual(mock_cur.executemany.call_count, 2)
        mock_conn.commit.assert_called_once()

    def test_run_retries_db_error_before_storing_offsets(self):
        sr_client = MagicMock()
        sr_client.get_schema.return_value = Schema(json.dumps(self.anomaly_schema), "AVRO")
        decoder = FastAvroDecoder(sr_client)

        good_cur = MagicMock()
        good_conn = MagicMock()
        good_conn.closed = False
        good_conn.cursor.return_value.__enter__.return_value = good_cur

        attempts = {"count": 0}

        def flaky_connect(_dsn):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise psycopg.OperationalError("Neon cold start timeout")
            return good_conn

        sink = PostgresSinkConsumer(
            dsn="postgresql://fake/db",
            decoder=decoder,
            conn_factory=flaky_connect,
        )

        raw = _encode_confluent_avro(
            self.anomaly_schema,
            4,
            {
                "trade_id": "777",
                "product_id": "BTC-USD",
                "trade_time": "2026-12-03T10:00:02.000Z",
                "price": Decimal("95000.00000000"),
                "quantity": Decimal("2.000000000000"),
                "trade_value": Decimal("190000.00000000"),
                "anomaly_type": "LARGE_TRADE",
                "threshold": Decimal("100000.00000000"),
            },
        )
        msg = _make_kafka_msg("trades_anomalies_sink", 0, 10, raw)

        stop_event = threading.Event()
        kafka_consumer = MagicMock()
        calls = {"n": 0}

        def consume_seq(**_kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return [msg]
            stop_event.set()
            return []

        kafka_consumer.consume.side_effect = consume_seq
        sink.run(kafka_consumer, stop_event, {("trades_anomalies_sink", 0)})

        self.assertEqual(attempts["count"], 2)
        kafka_consumer.store_offsets.assert_called_once_with(
            offsets=[TopicPartition("trades_anomalies_sink", 0, 11)]
        )
        good_conn.commit.assert_called_once()

    def test_wait_for_postgres_applies_schema_after_retry(self):
        stop_event = threading.Event()
        good_cur = MagicMock()
        good_conn = MagicMock()
        good_conn.__enter__.return_value = good_conn
        good_conn.cursor.return_value.__enter__.return_value = good_cur

        attempts = {"n": 0}

        def connect_seq(_dsn):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise psycopg.OperationalError("starting up")
            return good_conn

        ok = wait_for_postgres("postgresql://fake/db", stop_event, conn_factory=connect_seq)
        self.assertTrue(ok)
        self.assertEqual(attempts["n"], 2)
        good_conn.commit.assert_called_once()
        self.assertGreaterEqual(good_cur.execute.call_count, 2)

    def test_transient_decoder_error_retries_same_batch_without_skipping(self):
        import requests

        sr_client = MagicMock()
        sr_client.get_schema.side_effect = [
            requests.ConnectionError("sr down 1"),
            requests.ConnectionError("sr down 2"),
            requests.ConnectionError("sr down 3"),
            requests.ConnectionError("sr down 4"),
            Schema(json.dumps(self.anomaly_schema), "AVRO"),
        ]
        stop_event = threading.Event()
        decoder = FastAvroDecoder(sr_client, stop_event=stop_event)

        good_cur = MagicMock()
        good_conn = MagicMock()
        good_conn.closed = False
        good_conn.cursor.return_value.__enter__.return_value = good_cur

        sink = PostgresSinkConsumer(
            dsn="postgresql://fake/db",
            decoder=decoder,
            conn_factory=lambda _dsn: good_conn,
        )

        raw = _encode_confluent_avro(
            self.anomaly_schema,
            4,
            {
                "trade_id": "778",
                "product_id": "BTC-USD",
                "trade_time": "2026-12-03T10:00:02.000Z",
                "price": Decimal("95000.00000000"),
                "quantity": Decimal("2.000000000000"),
                "trade_value": Decimal("190000.00000000"),
                "anomaly_type": "LARGE_TRADE",
                "threshold": Decimal("100000.00000000"),
            },
        )
        msg = _make_kafka_msg("trades_anomalies_sink", 0, 20, raw)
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
            sink.run(kafka_consumer, stop_event, {("trades_anomalies_sink", 0)})

        good_conn.commit.assert_called_once()
        kafka_consumer.store_offsets.assert_called_once_with(
            offsets=[TopicPartition("trades_anomalies_sink", 0, 21)]
        )


if __name__ == "__main__":
    unittest.main()

