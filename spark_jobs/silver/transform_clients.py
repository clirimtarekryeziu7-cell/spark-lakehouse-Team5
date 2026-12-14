"""Reference Silver transformation & quarantine job for `clients`.

Demonstrates:
- String normalization and domain validation
- Quarantine routing (`silver_quarantine/clients`) with `dq_reasons: array<string>`
  and idempotent `_batch_date` partition replacement
- Deterministic deduplication (`Window.partitionBy(...).orderBy(...)`); extra copies of a
  `client_id` are quarantined as `duplicate_client_id`, so no row is lost
- Emitting structured `DQCheckResult`s to `dq/dq_audit_results` and enforcing
  the hard DQ gate before Silver is written
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType, TimestampType

from dq.checks import check_expected_schema, check_unique_key
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)
from spark_jobs.silver.crm_checks import build_result, quarantine_ratio_result

VALID_CLIENT_TIERS = ("Standard", "Silver", "Gold", "Enterprise")

SILVER_CLIENTS_SCHEMA = StructType(
    [
        StructField("client_id", StringType()),
        StructField("client_name", StringType()),
        StructField("tier", StringType()),
        StructField("_batch_date", DateType()),
        StructField("_ingested_at", TimestampType()),
        StructField("_source_file", StringType()),
        StructField("_silver_updated_at", TimestampType()),
    ]
)


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def transform_clients(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Transform `bronze/clients` into `silver/silver_clients` and `silver_quarantine/clients`."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "clients")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_clients")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "clients")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    bronze_df = spark.read.format("delta").load(bronze_path)

    normalized_df = (
        bronze_df.withColumn("client_id", _clean_str("client_id"))
        .withColumn("client_name", _clean_str("client_name"))
        .withColumn("tier", _clean_str("tier"))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    reason_exprs = F.array(
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(F.col("client_name").isNull(), F.lit("missing_client_name")),
        F.when(
            F.col("tier").isNull() | (~F.col("tier").isin(*VALID_CLIENT_TIERS)),
            F.lit("invalid_client_tier"),
        ),
    )
    evaluated_df = normalized_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda reason: reason.isNotNull())
    )

    # Deterministic dedup among valid rows; extra copies are quarantined, not dropped.
    passed = F.size("dq_reasons") == 0
    dedup_window = Window.partitionBy("client_id", passed).orderBy(
        F.col("_ingested_at").desc(),
        F.col("client_name").asc(),
        F.col("tier").asc(),
    )
    checked_df = (
        evaluated_df.withColumn("_rn", F.row_number().over(dedup_window))
        .withColumn(
            "dq_reasons",
            F.when(passed & (F.col("_rn") > 1), F.array(F.lit("duplicate_client_id"))).otherwise(
                F.col("dq_reasons")
            ),
        )
        .drop("_rn")
    )

    quarantine_df = checked_df.filter(F.size("dq_reasons") > 0)
    valid_df = (
        checked_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    # Write quarantine table idempotently by `_batch_date`.
    if DeltaTable.isDeltaTable(spark, quarantine_path):
        DeltaTable.forPath(spark, quarantine_path).delete(f"_batch_date = DATE '{batch_date}'")
        if not quarantine_df.isEmpty():
            (
                quarantine_df.write.format("delta")
                .mode("append")
                .partitionBy("_batch_date")
                .save(quarantine_path)
            )
    else:
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .save(quarantine_path)
        )

    # Data Quality checks & audit persistence.
    read_count = bronze_df.count()
    valid_count = valid_df.count()
    quarantined_count = quarantine_df.count()
    info = {
        "run_id": resolved_run_id,
        "batch_date": batch_date,
        "table_name": "silver_clients",
    }
    results = [
        check_not_null(valid_df, "client_id", severity="ERROR", layer="silver", **info),
        check_unique_key(valid_df, ["client_id"], layer="silver", **info),
        build_result(
            "row_reconciliation",
            "ERROR",
            abs(read_count - valid_count - quarantined_count),
            read_count,
            **info,
        ),
        quarantine_ratio_result(quarantined_count, read_count, **info),
        check_expected_schema(valid_df, SILVER_CLIENTS_SCHEMA, layer="silver", **info),
    ]
    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)  # before the write: a failed gate leaves Silver as it was

    # Write cleansed Silver table idempotently (full-load dimension overwrite).
    (
        valid_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )

    return valid_df, quarantine_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform bronze/clients into silver_clients.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-clients")
    try:
        valid_df, quarantine_df = transform_clients(
            spark,
            batch_date=args.batch_date,
            lakehouse_root=args.lakehouse_root,
            run_id=args.run_id,
        )
        print(
            f"Silver clients complete for batch_date={args.batch_date}: "
            f"valid={valid_df.count()}, quarantined={quarantine_df.count()}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
