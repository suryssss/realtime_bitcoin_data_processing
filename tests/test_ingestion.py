import json
import os
import unittest
from unittest.mock import MagicMock, patch

from ingestion.event_parser import normalize_timestamp, parse_market_trade
from ingestion.producer import publish_trade
from ingestion.validator import validate_trade


class TestIngestionPipeline(unittest.TestCase):
    def test_parse_market_trade_handles_malformed_json(self):
        self.assertEqual(parse_market_trade("{not-json"), [])

    def test_parse_market_trade_handles_invalid_timestamp_without_crashing(self):
        msg = json.dumps({
            "channel": "market_trades",
            "events": [
                {
                    "type": "update",
                    "trades": [
                        {
                            "trade_id": "100",
                            "product_id": "btc-usd",
                            "price": "95000.00",
                            "size": "0.1",
                            "side": "buy",
                            "time": None,
                        },
                        {
                            "trade_id": "101",
                            "product_id": "btc-usd",
                            "price": "95001.00",
                            "size": "0.2",
                            "side": "sell",
                            "time": "2026-12-03T10:00:00.123456Z",
                        },
                    ],
                }
            ],
        })

        parsed = parse_market_trade(msg)
        self.assertEqual(len(parsed), 2)
        # Valid timestamp trade sorts first chronologically, invalid timestamp is preserved for validator
        self.assertEqual(parsed[0]["trade_id"], "101")
        self.assertEqual(parsed[0]["product_id"], "BTC-USD")
        self.assertEqual(parsed[0]["side"], "SELL")
        self.assertEqual(parsed[0]["trade_time"], "2026-12-03T10:00:00.123Z")

        self.assertEqual(parsed[1]["trade_id"], "100")
        ok, errs = validate_trade(parsed[1], allowed_products={"BTC-USD"})
        self.assertFalse(ok)
        self.assertTrue(any("timestamp" in e.lower() for e in errs))

    def test_parse_market_trade_sorts_snapshot_chronologically(self):
        msg = json.dumps({
            "channel": "market_trades",
            "events": [
                {
                    "type": "snapshot",
                    "trades": [
                        {
                            "trade_id": "12",
                            "product_id": "ETH-USD",
                            "price": "3502.0",
                            "size": "1.0",
                            "side": "BUY",
                            "time": "2026-12-03T10:00:00.500Z",
                        },
                        {
                            "trade_id": "11",
                            "product_id": "ETH-USD",
                            "price": "3501.0",
                            "size": "1.0",
                            "side": "SELL",
                            "time": "2026-12-03T10:00:00.500Z",
                        },
                        {
                            "trade_id": "10",
                            "product_id": "ETH-USD",
                            "price": "3500.0",
                            "size": "1.0",
                            "side": "BUY",
                            "time": "2026-12-03T10:00:00.100Z",
                        },
                    ],
                }
            ],
        })

        parsed = parse_market_trade(msg)
        self.assertEqual([t["trade_id"] for t in parsed], ["10", "11", "12"])

    def test_normalize_timestamp_preserves_bad_values(self):
        self.assertIsNone(normalize_timestamp(None))
        self.assertEqual(normalize_timestamp("not-a-date"), "not-a-date")
        self.assertEqual(normalize_timestamp("2026-12-03T10:00:00"), "2026-12-03T10:00:00")

    def test_validator_rejects_lowercase_side_and_tracks_env(self):
        trade = {
            "trade_id": "123",
            "product_id": "SOL-USD",
            "price": "220.5",
            "quantity": "1.5",
            "side": "buy",
            "trade_time": "2026-12-03T10:00:00.000Z",
        }
        with patch.dict(os.environ, {"PRODUCTS": "SOL-USD"}):
            valid, errs = validate_trade(trade)
            self.assertFalse(valid)
            self.assertIn("Unsupported side", errs)

            trade["side"] = "BUY"
            valid_upper, errs_upper = validate_trade(trade)
            self.assertTrue(valid_upper)
            self.assertEqual(errs_upper, [])

    def test_publish_trade_retries_buffer_error(self):
        producer = MagicMock()
        producer.produce.side_effect = [BufferError("queue full"), None]
        serializer = MagicMock(return_value=b"\x00\x00\x00\x00\x01payload")

        publish_trade(producer, serializer, {"product_id": "BTC-USD"})

        self.assertEqual(producer.produce.call_count, 2)
        producer.poll.assert_any_call(0.2)
        producer.poll.assert_any_call(0)


if __name__ == "__main__":
    unittest.main()

