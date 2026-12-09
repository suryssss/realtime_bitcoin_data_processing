import io
import json
import logging
import threading
import time
from typing import Any

import fastavro
import requests
from confluent_kafka import Consumer, KafkaError, KafkaException
from confluent_kafka.error import SerializationError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

logger = logging.getLogger("marketpulse-kafka")


class TransientDecoderError(RuntimeError):
    """Raised when schema resolution fails due to a transient Schema Registry/network error."""


def is_permanent_sr_error(exc: SchemaRegistryError) -> bool:
    """Only missing/invalid schema ID errors (404/422) are permanent per-message failures."""
    status = getattr(exc, "http_status_code", None)
    return status in (404, 422)


class FastAvroDecoder:
    """Decode Confluent-framed Avro payloads with fastavro, cached by schema ID."""

    def __init__(
        self,
        schema_registry_client: SchemaRegistryClient,
        stop_event: threading.Event | None = None,
    ):
        self._sr_client = schema_registry_client
        self._stop_event = stop_event
        self._parsed_by_id: dict[int, Any] = {}
        self._fallback = AvroDeserializer(
            schema_registry_client,
            conf={"subject.name.strategy.type": "TOPIC"},
        )

    def _get_schema_with_retry(self, schema_id: int) -> Any:
        delay = 0.2
        max_attempts = 4
        for attempt in range(1, max_attempts + 1):
            try:
                return self._sr_client.get_schema(schema_id)
            except SchemaRegistryError as exc:
                if is_permanent_sr_error(exc):
                    raise ValueError(f"Unknown schema ID {schema_id}: {exc}") from exc
                if attempt == max_attempts:
                    raise TransientDecoderError(f"Schema Registry error for schema {schema_id}: {exc}") from exc
                logger.warning("Transient Schema Registry error (%s); retrying in %.1fs", exc, delay)
            except (requests.RequestException, OSError, TimeoutError) as exc:
                if attempt == max_attempts:
                    raise TransientDecoderError(f"Schema Registry unreachable for schema {schema_id}: {exc}") from exc
                logger.warning("Schema Registry network error (%s); retrying in %.1fs", exc, delay)

            if self._stop_event is not None and self._stop_event.wait(delay):
                raise TransientDecoderError("Interrupted during Schema Registry retry")
            if self._stop_event is None:
                time.sleep(delay)
            delay = min(delay * 2.0, 2.0)

        raise TransientDecoderError(f"Exhausted retries fetching schema {schema_id}")

    def decode(self, payload: bytes, topic: str) -> dict[str, Any]:
        """Deserialize Confluent wire-format Avro bytes into a Python dictionary."""
        if payload is None:
            raise ValueError("Empty message payload")

        if len(payload) > 5 and payload[0] == 0:
            schema_id = int.from_bytes(payload[1:5], "big")
            parsed_schema = self._parsed_by_id.get(schema_id)
            if parsed_schema is None:
                schema = self._get_schema_with_retry(schema_id)
                if schema.references or schema.rule_set or not schema.schema_str:
                    self._parsed_by_id[schema_id] = False
                    parsed_schema = False
                else:
                    parsed_schema = fastavro.parse_schema(json.loads(schema.schema_str))
                    self._parsed_by_id[schema_id] = parsed_schema

            if parsed_schema is not False:
                return fastavro.schemaless_reader(io.BytesIO(payload[5:]), parsed_schema)

        try:
            return self._fallback(payload, SerializationContext(topic, MessageField.VALUE))
        except SchemaRegistryError as exc:
            if is_permanent_sr_error(exc):
                raise SerializationError(str(exc)) from exc
            raise TransientDecoderError(f"Fallback Schema Registry error: {exc}") from exc
        except (requests.RequestException, OSError, TimeoutError) as exc:
            raise TransientDecoderError(f"Fallback Schema Registry unreachable: {exc}") from exc


def commit_stored_offsets(consumer: Consumer) -> None:
    """Synchronously commit previously stored offsets, ignoring empty offset state."""
    try:
        consumer.commit(asynchronous=False)
    except KafkaException as exc:
        err = exc.args[0] if exc.args else None
        if isinstance(err, KafkaError) and err.code() == KafkaError._NO_OFFSET:
            return
        raise

