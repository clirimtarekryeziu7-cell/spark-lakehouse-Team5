"""Pytest fixtures for local PySpark & Delta Lake unit tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Provide a local Delta-enabled SparkSession shared across the test session."""
    session = get_spark_session(
        app_name="test-clients-pipeline",
        master="local[2]",
        shuffle_partitions=2,
        extra_conf={
            "spark.ui.enabled": "false",
            "spark.eventLog.enabled": "false",
            "spark.sql.warehouse.dir": "/tmp/spark-warehouse-tests",
            # The whole suite shares one JVM; the 1g default ran out of heap in CI once
            # the suite grew past ~35 Spark tests. Only applies when this fixture starts the JVM.
            "spark.driver.memory": "2g",
        },
    )
    yield session
    session.stop()


@pytest.fixture(autouse=True)
def _release_spark_memory(request: pytest.FixtureRequest) -> Iterator[None]:
    """After each Spark test, drop cached DataFrames and Delta's per-table log cache.

    Every test writes fresh Delta tables under its own `tmp_path`, and Delta keeps a cached
    `DeltaLog` per table path for the life of the JVM. Clearing both keeps heap use flat as
    the suite grows. Tests that don't use the `spark` fixture never start a JVM here.
    """
    yield
    if "spark" not in request.fixturenames:
        return
    session = request.getfixturevalue("spark")
    session.catalog.clearCache()
    session._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()
