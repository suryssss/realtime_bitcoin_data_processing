from pyspark import pipelines as dp

from pipeline_config import layer_table, read_kafka_bronze_stream


@dp.table(
    name=layer_table("bronze", "vwap_5m"),
    table_properties={"quality": "bronze"},
)
def vwap_5m():
    return read_kafka_bronze_stream(spark, dbutils, topic="vwap.5m")

