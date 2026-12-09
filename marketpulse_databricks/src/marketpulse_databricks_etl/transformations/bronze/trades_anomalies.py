from pyspark import pipelines as dp

from pipeline_config import layer_table, read_kafka_bronze_stream


@dp.table(
    name=layer_table("bronze", "trades_anomalies"),
    table_properties={"quality": "bronze"},
)
def trades_anomalies():
    return read_kafka_bronze_stream(spark, dbutils, topic="trades_anomalies_sink")

