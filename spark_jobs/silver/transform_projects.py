"""Silver transformation for the full-load `projects` dimension.

Types `budget_eur`, quarantines invalid rows (including projects of unknown clients) and extra
copies of a `project_id` into `silver_quarantine/projects`, and overwrites `silver_projects`.
Needs `silver_clients` to exist. Re-running a `batch_date` is idempotent.
"""

from __future__ import annotations

import argparse

from pyspark import StorageLevel
from pyspark.sql import Column, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.checks import check_expected_schema
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import (
    BATCH_DATE_COL,
    CORRUPT_RECORD_COL,
    replace_partition,
    validate_batch_date,
    write_full_load,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.crm_checks import build_result, quarantine_ratio_result

TABLE_NAME = "silver_projects"
VALID_STATUSES = ("Planned", "Active", "Completed", "OnHold")

SILVER_PROJECTS_SCHEMA = StructType(
    [
        StructField("project_id", StringType()),
        StructField("client_id", StringType()),
        StructField("budget_eur", DoubleType()),
        StructField("status", StringType()),
        StructField(BATCH_DATE_COL, DateType()),
        StructField("_ingested_at", TimestampType()),
        StructField("_silver_updated_at", TimestampType()),
    ]
)


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Transform `bronze/projects` into `silver/silver_projects` and its quarantine."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    silver_path = join_path(lakehouse, "silver", TABLE_NAME)
    quarantine_path = join_path(lakehouse, "silver_quarantine", "projects")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    bronze_df = spark.read.format("delta").load(join_path(lakehouse, "bronze", "projects"))
    known_clients = (
        spark.read.format("delta")
        .load(join_path(lakehouse, "silver", "silver_clients"))
        .select("client_id")
        .withColumn("_known_client", F.lit(True))
    )

    parsed = bronze_df.select(
        _clean_str("project_id").alias("project_id"),
        _clean_str("client_id").alias("client_id"),
        F.col("budget_eur").alias("budget_raw"),
        F.col("budget_eur").cast("double").alias("budget_eur"),
        _clean_str("status").alias("status"),
        F.to_date(F.lit(batch_date)).alias(BATCH_DATE_COL),
        "_ingested_at",
        "_source_file",
        CORRUPT_RECORD_COL,
    ).join(F.broadcast(known_clients), on="client_id", how="left")

    reasons = F.array(
        F.when(F.col(CORRUPT_RECORD_COL).isNotNull(), F.lit("malformed_record")),
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(
            F.col("client_id").isNotNull() & F.col("_known_client").isNull(),
            F.lit("unknown_client_id"),
        ),
        F.when(
            F.col("budget_eur").isNull() | F.isnan("budget_eur") | (F.col("budget_eur") <= 0),
            F.lit("invalid_budget"),
        ),
        F.when(
            F.col("status").isNull() | ~F.col("status").isin(*VALID_STATUSES),
            F.lit("invalid_status"),
        ),
    )
    checked = parsed.withColumn("dq_reasons", F.filter(reasons, lambda r: r.isNotNull())).drop(
        "_known_client"
    )

    # Deterministic dedup among valid rows: newest ingest, then highest budget, client, status.
    passed = F.size("dq_reasons") == 0
    window = Window.partitionBy("project_id", passed).orderBy(
        F.col("_ingested_at").desc(), F.col("budget_eur").desc(), "client_id", "status"
    )
    checked = (
        checked.withColumn("_rn", F.row_number().over(window))
        .withColumn(
            "dq_reasons",
            F.when(passed & (F.col("_rn") > 1), F.array(F.lit("duplicate_project_id"))).otherwise(
                F.col("dq_reasons")
            ),
        )
        .drop("_rn")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    valid = (
        checked.filter(F.size("dq_reasons") == 0)
        .select("project_id", "client_id", "budget_eur", "status", BATCH_DATE_COL, "_ingested_at")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )
    quarantine = checked.filter(F.size("dq_reasons") > 0)

    try:
        read_count = bronze_df.count()
        valid_count = valid.count()
        quarantined_count = quarantine.count()
        info = {
            "run_id": run_id or f"manual-{batch_date}",
            "batch_date": batch_date,
            "table_name": TABLE_NAME,
        }
        duplicate_keys = valid_count - valid.select("project_id").distinct().count()
        results = [
            check_not_null(valid, "project_id", severity="ERROR", layer="silver", **info),
            build_result("unique_project_id", "ERROR", duplicate_keys, valid_count, **info),
            build_result(
                "row_reconciliation",
                "ERROR",
                abs(read_count - valid_count - quarantined_count),
                read_count,
                **info,
            ),
            quarantine_ratio_result(quarantined_count, read_count, **info),
            check_expected_schema(valid, SILVER_PROJECTS_SCHEMA, layer="silver", **info),
        ]

        replace_partition(spark, quarantine, quarantine_path, batch_date)
        write_audit_results(spark, results, audit_path)
        enforce_dq_gate(results)
        write_full_load(valid, silver_path)
    finally:
        checked.unpersist()

    print(
        f"projects read: {read_count} quarantined: {quarantined_count} saved: {valid_count}",
        flush=True,
    )
    return {"read": read_count, "valid": valid_count, "quarantined": quarantined_count}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_projects.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-projects")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
