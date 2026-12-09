"""Pytest configuration for unit and optional Databricks Connect integration tests."""

import csv
import json
import os
import pathlib
from typing import Any

import pytest


@pytest.fixture()
def spark() -> Any:
    """Provide a lazy DatabricksSession only when Databricks compute env vars are configured."""
    if not (
        os.environ.get("DATABRICKS_HOST")
        or os.environ.get("DATABRICKS_CONFIG_PROFILE")
        or os.environ.get("SPARK_REMOTE")
    ):
        pytest.skip("Databricks Connect credentials not configured for integration Spark test")

    from databricks.connect import DatabricksSession
    from databricks.sdk import WorkspaceClient

    conf = WorkspaceClient().config
    if not (conf.serverless_compute_id or conf.cluster_id or os.environ.get("SPARK_REMOTE")):
        os.environ["DATABRICKS_SERVERLESS_COMPUTE_ID"] = "auto"

    if hasattr(DatabricksSession.builder, "validateSession"):
        return DatabricksSession.builder.validateSession().getOrCreate()
    return DatabricksSession.builder.getOrCreate()


@pytest.fixture()
def load_fixture(spark: Any):
    """Load JSON or CSV test data from fixtures/ into a Spark DataFrame."""

    def _loader(filename: str):
        path = pathlib.Path(__file__).parent.parent / "fixtures" / filename
        suffix = path.suffix.lower()
        if suffix == ".json":
            rows = json.loads(path.read_text(encoding="utf-8"))
            return spark.createDataFrame(rows)
        if suffix == ".csv":
            with path.open(newline="", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            return spark.createDataFrame(rows)
        raise ValueError(f"Unsupported fixture type for: {filename}")

    return _loader
