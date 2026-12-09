import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

ETL_DIR = Path(__file__).resolve().parent.parent / "src" / "marketpulse_databricks_etl"
if str(ETL_DIR) not in sys.path:
    sys.path.insert(0, str(ETL_DIR))


class TestPipelineConfig(unittest.TestCase):
    def test_jaas_escaping_and_layer_table_defaults(self):
        fake_pyspark = MagicMock()
        with patch.dict(sys.modules, {"pyspark": fake_pyspark, "pyspark.sql": fake_pyspark.sql, "pyspark.sql.functions": fake_pyspark.sql.functions}):
            import importlib
            import pipeline_config

            importlib.reload(pipeline_config)
            self.assertEqual(pipeline_config._escape_jaas_value("abc'def\\ghi"), "abc\\'def\\\\ghi")
            fake_pyspark.sql.SparkSession.getActiveSession.return_value = None
            self.assertEqual(pipeline_config.layer_table("silver", "trades"), "silver.trades")

            mock_spark = MagicMock()
            mock_spark.conf.get.return_value = "dev_alice_silver"
            fake_pyspark.sql.SparkSession.getActiveSession.return_value = mock_spark
            self.assertEqual(pipeline_config.layer_table("silver", "trades"), "dev_alice_silver.trades")


if __name__ == "__main__":
    unittest.main()

