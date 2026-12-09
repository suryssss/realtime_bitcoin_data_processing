import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import redis

BASE_DIR = Path(__file__).resolve().parents[2]
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from processing.redis.config import REDIS_CONFIG  # noqa: E402


class MarketStateReader:
    """Read real-time product market snapshots stored in Redis hashes."""

    def __init__(self, redis_client: redis.Redis | None = None):
        self._client = redis_client or redis.Redis(**REDIS_CONFIG)
        self._owns_client = redis_client is None

    def get_product_snapshot(self, product_id: str) -> dict[str, Any]:
        """Fetch latest trade, 1m candle, 5m VWAP, and anomaly state for a product in one pipeline."""
        pid = product_id.strip().upper()
        keys = {
            "latest_trade": f"market:{pid}:latest",
            "candle_1m": f"market:{pid}:candle:1m",
            "vwap_5m": f"market:{pid}:vwap:5m",
            "latest_anomaly": f"market:{pid}:anomaly:latest",
        }
        pipe = self._client.pipeline(transaction=False)
        for redis_key in keys.values():
            pipe.hgetall(redis_key)
        raw_results = pipe.execute()

        now_ms = int(time.time() * 1000)
        snapshot: dict[str, Any] = {"product_id": pid}
        for section, payload in zip(keys.keys(), raw_results):
            if payload:
                event_ts = payload.get("_event_timestamp")
                if event_ts and str(event_ts).isdigit():
                    payload["_age_ms"] = max(0, now_ms - int(event_ts))
                snapshot[section] = payload
            else:
                snapshot[section] = None
        return snapshot

    def get_cdc_state(self, product_id: str) -> dict[str, Any]:
        """Fetch CDC-synced product config, alert rules, and latest triggered alert from Redis."""
        pid = product_id.strip().upper()
        pipe = self._client.pipeline(transaction=False)
        pipe.hgetall(f"config:product:{pid}")
        pipe.hgetall(f"config:alerts:{pid}")
        pipe.hgetall(f"market:{pid}:alert:latest")
        prod_cfg, alerts_raw, latest_alert = pipe.execute()

        rules: list[dict[str, Any]] = []
        if alerts_raw and alerts_raw.get("rules_json"):
            try:
                rules = json.loads(alerts_raw["rules_json"])
            except json.JSONDecodeError:
                rules = []

        return {
            "product_id": pid,
            "product_config": prod_cfg or None,
            "alert_rules": rules,
            "latest_alert": latest_alert or None,
        }

    def close(self) -> None:
        if self._owns_client:
            self._client.close()


if __name__ == "__main__":
    products = [p.strip() for p in os.getenv("PRODUCTS", "BTC-USD,ETH-USD,SOL-USD").split(",") if p.strip()]
    reader = MarketStateReader()
    try:
        snapshots = [reader.get_product_snapshot(p) for p in products]
        print(json.dumps(snapshots, indent=2))
    finally:
        reader.close()

