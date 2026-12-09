import json
import os
import sys
import time
from pathlib import Path

import requests

CONNECT_URL = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")
CONFIG_PATH = Path(__file__).resolve().parent / "debezium-postgres-connector.json"


def wait_for_connect(timeout_seconds: int = 60) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            resp = requests.get(f"{CONNECT_URL}/connectors", timeout=3)
            if resp.status_code == 200:
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    raise TimeoutError(f"Kafka Connect not ready at {CONNECT_URL} within {timeout_seconds}s")


def register_connector() -> dict:
    payload = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    name = payload["name"]
    config = payload["config"]

    resp = requests.put(
        f"{CONNECT_URL}/connectors/{name}/config",
        json=config,
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def main() -> int:
    wait_for_connect()
    result = register_connector()
    print(f"Registered Debezium connector '{result.get('name')}' successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

