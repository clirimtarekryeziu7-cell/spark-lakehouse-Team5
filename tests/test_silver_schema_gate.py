"""A failed `expected_schema` check fails the job and leaves the published Silver table alone."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from dq.framework import DQGateFailedError
from spark_jobs.bronze import ingest_reference
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.io import write_full_load
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver import transform_projects
from spark_jobs.silver.transform_clients import transform_clients

BATCH_DATE = "2026-01-01"
WRONG_SCHEMA = StructType([StructField("project_id", StringType())])


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _silver(spark, lakehouse: Path, table: str) -> list:
    path = join_path(str(lakehouse), "silver", table)
    return sorted(spark.read.format("delta").load(path).collect())


@pytest.fixture
def lakehouse(spark, tmp_path: Path) -> Path:
    """Bronze clients and projects, with both Silver tables already published once."""
    landing = tmp_path / "landing"
    lake = tmp_path / "lakehouse"
    _write(landing / "clients" / "clients.csv", "client_id,client_name,tier\nCLI_1,Acme,Gold\n")
    _write(
        landing / "projects" / "projects.csv",
        "project_id,client_id,budget_eur,status\nPRJ_1,CLI_1,100.0,Active\n",
    )
    _write(landing / "survey_questions" / "survey_questions.json", "[]")
    ingest_clients(spark, BATCH_DATE, str(landing), str(lake))
    ingest_reference.run(spark, BATCH_DATE, str(landing), str(lake))
    transform_clients(spark, BATCH_DATE, str(lake))
    transform_projects.run(spark, BATCH_DATE, str(lake))
    return lake


def test_clients_unexpected_column_keeps_old_silver(spark, lakehouse: Path) -> None:
    before = _silver(spark, lakehouse, "silver_clients")
    path = join_path(str(lakehouse), "bronze", "clients")
    changed = spark.read.format("delta").load(path).withColumn("surprise", F.lit("x"))
    write_full_load(changed.localCheckpoint(), path)

    with pytest.raises(DQGateFailedError, match="expected_schema"):
        transform_clients(spark, BATCH_DATE, str(lakehouse))
    assert _silver(spark, lakehouse, "silver_clients") == before


def test_projects_wrong_schema_keeps_old_silver(
    spark, lakehouse: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = _silver(spark, lakehouse, "silver_projects")
    monkeypatch.setattr(transform_projects, "SILVER_PROJECTS_SCHEMA", WRONG_SCHEMA)

    with pytest.raises(DQGateFailedError, match="expected_schema"):
        transform_projects.run(spark, BATCH_DATE, str(lakehouse))
    assert _silver(spark, lakehouse, "silver_projects") == before
