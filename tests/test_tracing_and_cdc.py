import json
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from processing.common.tracing import (
    extract_trace_context,
    inject_trace_headers,
    start_linked_consumer_span,
)
from tests.test_backend_api import TestBackendAPI


class TestTracingAndCdc(unittest.TestCase):
    def test_kafka_header_trace_propagation_roundtrip(self):
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        tracer = provider.get_tracer("test-tracer")

        with patch("opentelemetry.trace.get_tracer", return_value=tracer):
            with tracer.start_as_current_span("kafka.produce") as prod_span:
                prod_ctx = prod_span.get_span_context()
                headers = inject_trace_headers([("custom", "v")])

                self.assertTrue(any(k == "custom" and v == "v" for k, v in headers))
                traceparent = [v for k, v in headers if k == "traceparent"]
                self.assertEqual(len(traceparent), 1)

                kafka_msg_headers = [(k, v.encode("utf-8")) for k, v in headers]
                extracted = extract_trace_context(kafka_msg_headers)
                self.assertIsNotNone(extracted)

                with start_linked_consumer_span(tracer, "redis.flush_batch", kafka_msg_headers) as cons_span:
                    cons_ctx = cons_span.get_span_context()
                    self.assertEqual(cons_ctx.trace_id, prod_ctx.trace_id)

        spans = exporter.get_finished_spans()
        self.assertEqual(len(spans), 2)
        self.assertEqual(spans[0].context.trace_id, spans[1].context.trace_id)

    def test_debezium_connector_config_valid(self):
        with open("cdc/debezium-postgres-connector.json", "r", encoding="utf-8") as fh:
            cfg = json.load(fh)
        self.assertEqual(cfg["name"], "marketpulse-postgres-cdc-connector")
        self.assertEqual(cfg["config"]["database.hostname"], "postgres-cdc")
        self.assertEqual(cfg["config"]["table.include.list"], "public.product_configs,public.alert_rules")

    def test_cdc_config_endpoints(self):
        now = datetime(2026, 12, 9, 10, 0, 0, tzinfo=timezone.utc)
        rows = {
            "product_configs": [
                {
                    "product_id": "BTC-USD",
                    "is_active": True,
                    "whale_threshold_usd": 150000.0,
                    "updated_at": now,
                }
            ],
            "alert_rules": [
                {
                    "rule_id": 1,
                    "product_id": "BTC-USD",
                    "condition_type": "PRICE_ABOVE",
                    "threshold": 100000.0,
                    "enabled": True,
                    "created_at": now,
                }
            ],
        }
        helper = TestBackendAPI()
        with helper._build_client(rows_by_query=rows) as client:
            r1 = client.get("/api/v1/configs/products")
            self.assertEqual(r1.status_code, 200)
            self.assertEqual(r1.json()[0]["whale_threshold_usd"], 150000.0)

            r2 = client.put("/api/v1/configs/products/BTC-USD", json={"whale_threshold_usd": 150000.0})
            self.assertEqual(r2.status_code, 200)

            r3 = client.post(
                "/api/v1/configs/alerts",
                json={"product_id": "BTC-USD", "condition_type": "PRICE_ABOVE", "threshold": 100000.0},
            )
            self.assertEqual(r3.status_code, 201)
            self.assertEqual(r3.json()["rule_id"], 1)


if __name__ == "__main__":
    unittest.main()

