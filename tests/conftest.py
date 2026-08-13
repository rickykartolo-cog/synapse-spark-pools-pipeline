"""Pytest fixtures and configuration for local validation."""

import os
import sys
import shutil
import tempfile
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

import pytest


def pytest_configure(config):
    config.addinivalue_line("markers", "spark: requires a local Spark 3.4 + Delta 2.4 runtime")


@pytest.fixture(scope="session")
def spark():
    """Local Spark session with Delta Lake 2.4 support."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    warehouse_dir = tempfile.mkdtemp(prefix="spark_warehouse_")
    builder = (
        SparkSession.builder
        .appName("synapse-pipeline-validation")
        .master("local[*]")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.microsoft.delta.optimizeWrite.enabled", "true")
        .config("spark.sql.shuffle.partitions", "4")
    )

    # If delta-spark is installed, use its pip-based configuration; otherwise
    # rely on the io.delta package being on the classpath.
    try:
        from delta import configure_spark_with_delta_pip
        spark = configure_spark_with_delta_pip(builder, extra_packages=["delta-spark==2.4.0"]).getOrCreate()
    except Exception:
        spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()
    shutil.rmtree(warehouse_dir, ignore_errors=True)


@pytest.fixture
def tmp_lake():
    """Temporary directory that acts as the local data lake root."""
    path = tempfile.mkdtemp(prefix="lake_")
    yield Path(path)
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def notebook_namespace(spark, tmp_lake, monkeypatch):
    """Namespace and mssparkutils setup for executing notebook source cells."""
    import notebookutils
    from notebookutils import mssparkutils

    mssparkutils.set_notebook_name("local-test-notebook")
    namespace = {
        "spark": spark,
        "mssparkutils": mssparkutils,
        "storage_account": "local",
        "LAKE": str(tmp_lake),
    }
    return namespace
