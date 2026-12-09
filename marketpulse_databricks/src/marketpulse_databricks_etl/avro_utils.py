from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import col, expr


def _get_schema_registry_options(dbutils_obj: Any, scope: str = "marketpulse") -> tuple[str | None, dict[str, str]]:
    """Optionally resolve Schema Registry URL and auth from Databricks secrets."""
    if dbutils_obj is None:
        return None, {}

    try:
        sr_url = dbutils_obj.secrets.get(scope=scope, key="schema_registry_url").strip()
    except Exception:
        return None, {}

    if not sr_url:
        return None, {}

    options: dict[str, str] = {"mode": "PERMISSIVE"}
    try:
        sr_key = dbutils_obj.secrets.get(scope=scope, key="schema_registry_api_key").strip()
        sr_secret = dbutils_obj.secrets.get(scope=scope, key="schema_registry_api_secret").strip()
        if sr_key and sr_secret:
            options["confluent.schema.registry.basic.auth.credentials.source"] = "USER_INFO"
            options["confluent.schema.registry.basic.auth.user.info"] = f"{sr_key}:{sr_secret}"
    except Exception:
        pass

    return sr_url, options


def decode_confluent_avro(
    raw_df: DataFrame,
    topic: str,
    fallback_schema: str,
    output_col: str,
    dbutils_obj: Any = None,
) -> DataFrame:
    """Decode Confluent-framed Avro messages, preferring Schema Registry when configured."""
    valid_payloads = raw_df.filter(
        col("value").isNotNull() & (expr("length(value)") > 5)
    )

    sr_url, sr_options = _get_schema_registry_options(dbutils_obj)
    if sr_url:
        return valid_payloads.withColumn(
            output_col,
            from_avro(
                col("value"),
                options=sr_options,
                subject=f"{topic}-value",
                schemaRegistryAddress=sr_url,
            ),
        )

    return valid_payloads.withColumn(
        "avro_payload",
        expr("substring(value, 6)"),
    ).withColumn(
        output_col,
        from_avro(col("avro_payload"), fallback_schema, options={"mode": "PERMISSIVE"}),
    )

