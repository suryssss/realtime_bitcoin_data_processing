import json
import os
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

CONNECT_URL = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")
CONFIG_PATH = Path(__file__).resolve().parent / "debezium-postgres-connector.json"


def build_connector_config(raw_config: dict) -> dict:
    """Resolve environment placeholders in the Debezium connector template."""
    replacements = {
        "${CDC_POSTGRES_HOST}": os.getenv("CDC_POSTGRES_HOST", raw_config.get("database.hostname", "postgres-cdc")),
        "${CDC_POSTGRES_PORT}": os.getenv("CDC_POSTGRES_PORT", raw_config.get("database.port", "5432")),
        "${CDC_POSTGRES_DB}": os.getenv("CDC_POSTGRES_DB", "marketpulse_cdc"),
        "${CDC_POSTGRES_USER}": os.environ["CDC_POSTGRES_USER"],
        "${CDC_POSTGRES_PASSWORD}": os.environ["CDC_POSTGRES_PASSWORD"],
    }
    resolved = {}
    for key, value in raw_config.items():
        if isinstance(value, str) and value in replacements:
            resolved[key] = replacements[value]
        else:
            resolved[key] = value
    if os.getenv("CDC_POSTGRES_HOST"):
        resolved["database.hostname"] = os.getenv("CDC_POSTGRES_HOST", resolved["database.hostname"])
    if os.getenv("CDC_POSTGRES_PORT"):
        resolved["database.port"] = os.getenv("CDC_POSTGRES_PORT", resolved["database.port"])
    if os.getenv("DEBEZIUM_TOPIC_REPLICATION_FACTOR"):
        resolved["topic.creation.default.replication.factor"] = os.getenv("DEBEZIUM_TOPIC_REPLICATION_FACTOR")
    return resolved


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
    config = build_connector_config(payload["config"])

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

