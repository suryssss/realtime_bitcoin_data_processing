from pyspark import pipelines as dp

from pipeline_config import layer_table, read_kafka_bronze_stream


@dp.table(
    name=layer_table("bronze", "candles_1m"),
    table_properties={"quality": "bronze"},
)
def candles_1m():
    return read_kafka_bronze_stream(spark, dbutils, topic="candles.1m")

