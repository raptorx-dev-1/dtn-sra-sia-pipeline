"""Shared fixtures.

Spark fixture is session-scoped and Delta-enabled. Tests requiring Spark must
declare the `spark` fixture; non-Spark tests pay no startup cost.
"""

from __future__ import annotations

import os
import shutil
import tempfile
from pathlib import Path

import pytest

FIXTURES_DIR = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def spark():
    """Session-scoped local SparkSession with Delta Lake configured."""
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse_dir = tempfile.mkdtemp(prefix="sia_test_warehouse_")
    builder = (
        SparkSession.builder.appName("sia_ingestion_tests")
        .master("local[2]")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    yield spark

    spark.stop()
    shutil.rmtree(warehouse_dir, ignore_errors=True)


@pytest.fixture
def test_catalog(spark):
    """Per-test default catalog/schema, isolated by test name."""
    schema = "test_silver"
    bronze = "test_bronze"
    gold = "test_gold"
    spark.sql("CREATE DATABASE IF NOT EXISTS spark_catalog.default")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {bronze}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {gold}")
    yield {"catalog": "spark_catalog", "bronze": bronze, "silver": schema, "gold": gold}
    # Drop all tables in each schema to keep tests independent
    for s in (bronze, schema, gold):
        for row in spark.sql(f"SHOW TABLES IN {s}").collect():
            tbl = row["tableName"]
            spark.sql(f"DROP TABLE IF EXISTS {s}.{tbl}")


@pytest.fixture
def fixture_path():
    return FIXTURES_DIR


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """Strip stray DTN secrets from the env so tests aren't influenced by host env."""
    for k in ("SRA_CLIENT_ID", "SRA_CLIENT_SECRET", "SIA_CLIENT_ID", "SIA_CLIENT_SECRET"):
        monkeypatch.delenv(k, raising=False)
    yield


@pytest.fixture(scope="session", autouse=True)
def _silence_pyspark_logs():
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--driver-java-options=-Dlog4j.logLevel=ERROR pyspark-shell")
