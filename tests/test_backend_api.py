import unittest
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi.testclient import TestClient

from backend.main import create_app


class _FakeAsyncPool:
    def __init__(self, rows_by_query=None):
        self.rows_by_query = rows_by_query or {}
        self.opened = False
        self.closed = False

    async def open(self, wait=False):
        self.opened = True

    async def close(self):
        self.closed = True

    @asynccontextmanager
    async def connection(self):
        pool = self

        class _Conn:
            async def execute(self, sql, params=None):
                cur = MagicMock()
                sql_lower = sql.lower()
                if "from candles_1m" in sql_lower:
                    rows = list(pool.rows_by_query.get("candles_1m", []))
                elif "from vwap_5m" in sql_lower:
                    rows = list(pool.rows_by_query.get("vwap_5m", []))
                elif "from trades_recent" in sql_lower:
                    rows = list(pool.rows_by_query.get("trades_recent", []))
                elif "from anomalies" in sql_lower:
                    rows = list(pool.rows_by_query.get("anomalies", []))
                elif "from product_configs" in sql_lower or "update product_configs" in sql_lower:
                    rows = list(pool.rows_by_query.get("product_configs", []))
                elif "from alert_rules" in sql_lower or "into alert_rules" in sql_lower or "delete from alert_rules" in sql_lower:
                    rows = list(pool.rows_by_query.get("alert_rules", []))
                else:
                    rows = []
                cur.fetchall = AsyncMock(return_value=rows)
                cur.fetchone = AsyncMock(return_value=rows[0] if rows else None)
                return cur

        yield _Conn()


class _FakeAsyncRedis:
    def __init__(self, hashes=None, ping_exc=None):
        self.hashes = hashes or {}
        self.ping_exc = ping_exc

    async def ping(self):
        if self.ping_exc is not None:
            raise self.ping_exc
        return True

    async def aclose(self):
        return None

    def pipeline(self, transaction=False):
        redis_obj = self

        class _Pipe:
            def __init__(self):
                self._keys = []

            def hgetall(self, key):
                self._keys.append(key)
                return self

            async def execute(self):
                return [dict(redis_obj.hashes.get(k, {})) for k in self._keys]

        return _Pipe()


class TestBackendAPI(unittest.TestCase):
    @contextmanager
    def _build_client(self, hashes=None, rows_by_query=None, ping_exc=None):
        fake_redis = _FakeAsyncRedis(hashes=hashes, ping_exc=ping_exc)
        fake_pool = _FakeAsyncPool(rows_by_query=rows_by_query)

        with (
            patch("backend.main.create_pg_pool", return_value=fake_pool),
            patch("backend.main.create_cdc_pool", return_value=fake_pool),
            patch("backend.main.create_redis_client", return_value=fake_redis),
        ):
            app = create_app()
            with TestClient(app) as client:
                yield client

    def test_health_ok_and_degraded(self):
        with self._build_client() as client:
            resp = client.get("/health")
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.json(), {"status": "ok", "redis": "ok", "postgres": "ok"})

            metrics_resp = client.get("/metrics")
            self.assertEqual(metrics_resp.status_code, 200)
            self.assertIn("marketpulse_api_requests_total", metrics_resp.text)

        with self._build_client(ping_exc=ConnectionError("redis down")) as degraded_client:
            resp = degraded_client.get("/health")
            self.assertEqual(resp.status_code, 503)
            self.assertEqual(resp.json()["status"], "degraded")

    def test_products_and_snapshot(self):
        hashes = {
            "market:BTC-USD:latest": {"price": "95000.50", "_event_timestamp": "1796292000000"},
            "market:BTC-USD:candle:1m": {"close_price": "95000.50"},
        }
        with self._build_client(hashes=hashes) as client:
            prod_resp = client.get("/api/v1/products")
            self.assertEqual(prod_resp.status_code, 200)
            self.assertIn("BTC-USD", prod_resp.json()["products"])

            snap_resp = client.get("/api/v1/market/btc-usd/snapshot")
            self.assertEqual(snap_resp.status_code, 200)
            body = snap_resp.json()
            self.assertEqual(body["product_id"], "BTC-USD")
            self.assertEqual(body["latest_trade"]["price"], "95000.50")
            self.assertIn("_age_ms", body["latest_trade"])
            self.assertIsNone(body["vwap_5m"])

            bad_resp = client.get("/api/v1/market/DOGE-USD/candles")
            self.assertEqual(bad_resp.status_code, 404)

    def test_historical_candles_vwap_trades_and_anomalies(self):
        t0 = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)
        t1 = datetime(2026, 12, 3, 10, 1, 0, tzinfo=timezone.utc)
        rows = {
            "candles_1m": [
                # Returned newest-first from SQL DESC query; API reverses to chronological ASC
                {
                    "product_id": "BTC-USD",
                    "window_start": t1,
                    "window_end": datetime(2026, 12, 3, 10, 2, 0, tzinfo=timezone.utc),
                    "open_price": 95100.0,
                    "high_price": 95200.0,
                    "low_price": 95050.0,
                    "close_price": 95150.0,
                    "volume": 2.0,
                    "trade_count": 20,
                },
                {
                    "product_id": "BTC-USD",
                    "window_start": t0,
                    "window_end": t1,
                    "open_price": 95000.0,
                    "high_price": 95120.0,
                    "low_price": 94980.0,
                    "close_price": 95100.0,
                    "volume": 1.5,
                    "trade_count": 15,
                },
            ],
            "vwap_5m": [
                {
                    "product_id": "BTC-USD",
                    "window_start": t0,
                    "window_end": datetime(2026, 12, 3, 10, 5, 0, tzinfo=timezone.utc),
                    "vwap": 95075.25,
                    "total_volume": 10.0,
                    "trade_count": 100,
                }
            ],
            "trades_recent": [
                {
                    "trade_id": "501",
                    "product_id": "BTC-USD",
                    "price": 95150.0,
                    "quantity": 0.25,
                    "side": "BUY",
                    "trade_time": t1,
                    "exchange": "COINBASE",
                }
            ],
            "anomalies": [
                {
                    "trade_id": "901",
                    "product_id": "BTC-USD",
                    "trade_time": t1,
                    "price": 95150.0,
                    "quantity": 2.0,
                    "trade_value": 190300.0,
                    "anomaly_type": "LARGE_TRADE",
                    "threshold": 100000.0,
                }
            ],
        }

        with self._build_client(rows_by_query=rows) as client:
            c_resp = client.get("/api/v1/market/BTC-USD/candles")
            self.assertEqual(c_resp.status_code, 200)
            candles = c_resp.json()
            self.assertEqual(len(candles), 2)
            self.assertEqual(candles[0]["open_price"], 95000.0)  # t0 first (ASC)
            self.assertEqual(candles[1]["open_price"], 95100.0)  # t1 second

            v_resp = client.get("/api/v1/market/BTC-USD/vwap")
            self.assertEqual(v_resp.status_code, 200)
            self.assertEqual(v_resp.json()[0]["vwap"], 95075.25)

            t_resp = client.get("/api/v1/market/BTC-USD/trades")
            self.assertEqual(t_resp.status_code, 200)
            self.assertEqual(t_resp.json()[0]["trade_id"], "501")

            a_resp = client.get("/api/v1/anomalies?product_id=BTC-USD")
            self.assertEqual(a_resp.status_code, 200)
            self.assertEqual(a_resp.json()[0]["trade_value"], 190300.0)

    def test_websocket_streams_initial_snapshot(self):
        hashes = {
            "market:ETH-USD:latest": {
                "price": "3500.25",
                "_event_timestamp": "1796292000000",
                "_event_seq": "10",
            }
        }
        with self._build_client(hashes=hashes) as client:
            with client.websocket_connect("/ws/market/ETH-USD") as ws:
                msg = ws.receive_json()
                self.assertEqual(msg["product_id"], "ETH-USD")
                self.assertEqual(msg["latest_trade"]["price"], "3500.25")

    def test_unmatched_route_does_not_leak_path_to_prometheus(self):
        with self._build_client() as client:
            r404 = client.get("/nonexistent-scanner-probe-12345")
            self.assertEqual(r404.status_code, 404)
            metrics_text = client.get("/metrics").text
            self.assertIn('endpoint="__unmatched__"', metrics_text)
            self.assertNotIn("/nonexistent-scanner-probe-12345", metrics_text)

    def test_market_broadcast_hub_shares_single_redis_poller(self):
        import asyncio
        from backend.routes.ws import MarketBroadcastHub

        async def _run():
            fake_redis = _FakeAsyncRedis(
                hashes={
                    "market:BTC-USD:latest": {"price": "95000", "_event_timestamp": "1000", "_event_seq": "1"}
                }
            )
            hub = MarketBroadcastHub(poll_interval=0.05)
            q1, snap1 = await hub.subscribe("BTC-USD", fake_redis)
            q2, snap2 = await hub.subscribe("BTC-USD", fake_redis)
            self.assertEqual(snap1["latest_trade"]["price"], "95000")
            self.assertEqual(snap2["latest_trade"]["price"], "95000")
            self.assertEqual(len(hub._tasks), 1)

            fake_redis.hashes["market:BTC-USD:latest"] = {
                "price": "95500",
                "_event_timestamp": "2000",
                "_event_seq": "2",
            }
            upd1 = await asyncio.wait_for(q1.get(), timeout=1.0)
            upd2 = await asyncio.wait_for(q2.get(), timeout=1.0)
            self.assertEqual(upd1["latest_trade"]["price"], "95500")
            self.assertEqual(upd2["latest_trade"]["price"], "95500")

            await hub.unsubscribe("BTC-USD", q1)
            self.assertEqual(len(hub._tasks), 1)
            await hub.unsubscribe("BTC-USD", q2)
            self.assertEqual(len(hub._tasks), 0)
            await hub.close()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()

