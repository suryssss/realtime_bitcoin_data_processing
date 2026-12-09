import logging
import os
import sys
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

load_dotenv(BASE_DIR / ".env")

from ingestion.metrics import (  # noqa: E402
    KAFKA_DELIVERED,
    KAFKA_DELIVERY_BY_PRODUCT,
    KAFKA_DELIVERY_ERRORS,
)
from processing.common.tracing import init_tracing, inject_trace_headers  # noqa: E402

logger = logging.getLogger("marketpulse-ingestion")
_tracer = None


def _get_tracer():
    global _tracer
    if _tracer is None:
        _tracer = init_tracing("marketpulse-ingestion")
    return _tracer

# Load Avro schema from schemas/
SCHEMA_PATH = BASE_DIR / "schemas" / "trade.avsc"
with open(SCHEMA_PATH, "r", encoding="utf-8") as file:
    TRADE_SCHEMA = file.read()


def delivery_report(err, msg) -> None:
    """Kafka producer delivery callback updating Prometheus counters and logs."""
    product_id = "unknown"
    if msg is not None and msg.key() is not None:
        raw_key = msg.key()
        product_id = raw_key.decode("utf-8", errors="replace") if isinstance(raw_key, bytes) else str(raw_key)

    if err is not None:
        KAFKA_DELIVERY_ERRORS.inc()
        KAFKA_DELIVERY_BY_PRODUCT.labels(product_id=product_id, status="error").inc()
        logger.error("Kafka delivery failed | product_id=%s | err=%s", product_id, err)
    else:
        KAFKA_DELIVERED.inc()
        KAFKA_DELIVERY_BY_PRODUCT.labels(product_id=product_id, status="delivered").inc()
        logger.debug(
            "Message delivered | topic=%s | partition=%s | offset=%s | product_id=%s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            product_id,
        )


def create_producer() -> Producer:
    """Create a durable, idempotent Confluent Cloud Kafka producer."""
    config = {
        "bootstrap.servers": os.getenv("BOOTSTRAP_SERVERS"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": os.getenv("KAFKA_API_KEY"),
        "sasl.password": os.getenv("KAFKA_API_SECRET"),
        "client.id": "marketpulse-python-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 10,
        "compression.type": "lz4",
    }
    return Producer(config)


def create_avro_serializer() -> AvroSerializer:
    """Create a Confluent AvroSerializer bound to schemas/trade.avsc."""
    api_key = os.getenv("SCHEMA_REGISTRY_API_KEY") or os.getenv("SCHEMA_REGISTRY_API")
    api_secret = os.getenv("SCHEMA_REGISTRY_API_SECRET") or os.getenv("SCHEMA_REGISTRY_SECRET")

    schema_registry_config = {
        "url": os.getenv("SCHEMA_REGISTRY_URL"),
        "basic.auth.user.info": f"{api_key}:{api_secret}",
    }

    schema_registry_client = SchemaRegistryClient(schema_registry_config)

    return AvroSerializer(
        schema_registry_client,
        TRADE_SCHEMA,
        conf={
            "auto.register.schemas": True,
        },
    )


def publish_trade(producer: Producer, serializer: AvroSerializer, trade: dict) -> None:
    """Serialize a validated trade to Confluent Avro wire format and enqueue to Kafka."""
    tracer = _get_tracer()
    with tracer.start_as_current_span(
        "kafka.produce",
        attributes={
            "messaging.system": "kafka",
            "messaging.destination.name": "trades.raw",
            "marketpulse.product_id": str(trade.get("product_id", "")),
            "marketpulse.trade_id": str(trade.get("trade_id", "")),
        },
    ):
        serialized_value = serializer(
            trade,
            SerializationContext("trades.raw", MessageField.VALUE),
        )
        headers = inject_trace_headers()

        try:
            producer.produce(
                topic="trades.raw",
                key=str(trade["product_id"]),
                value=serialized_value,
                headers=headers,
                callback=delivery_report,
            )
        except BufferError:
            producer.poll(0.2)
            producer.produce(
                topic="trades.raw",
                key=str(trade["product_id"]),
                value=serialized_value,
                headers=headers,
                callback=delivery_report,
            )

        producer.poll(0)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    logger.info("Bootstrap Server configured: %s", bool(os.getenv("BOOTSTRAP_SERVERS")))
    logger.info("Kafka API Key configured: %s", bool(os.getenv("KAFKA_API_KEY")))
    logger.info("Schema Registry URL configured: %s", bool(os.getenv("SCHEMA_REGISTRY_URL")))

    prod = create_producer()
    ser = create_avro_serializer()
    logger.info("Producer and Avro Serializer initialized successfully!")
