"""Bronze ingestion for HR: `employees` (daily CSV snapshot) and `timesheets` (daily Parquet).

- `employees/date=<batch_date>/part-000.csv` — read with an explicit all-string schema (no lossy
  casts; empty `termination_date` / `churn_type` land as NULL; malformed rows kept in
  `_corrupt_record`). Silver applies types.
- `timesheets/date=<batch_date>/part-000.parquet` — Parquet is already typed, so native types
  are kept.

Both are partitioned by `_batch_date` and a run replaces only that partition (idempotent).
Both files are mandatory every day; a missing file fails the job.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType

from spark_jobs.common.io import CORRUPT_RECORD_COL, ingest_daily_file, string_schema
from spark_jobs.common.spark_session import get_lakehouse_root, get_landing_root, get_spark_session

EMPLOYEES_RAW_SCHEMA = string_schema(
    "emp_id",
    "full_name",
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
    "is_active",
    "termination_date",
    "churn_type",
    "snapshot_date",
    corrupt_record=True,
)

TIMESHEETS_RAW_SCHEMA = StructType(
    [
        StructField("ts_id", StringType(), nullable=True),
        StructField("emp_id", StringType(), nullable=True),
        StructField("project_id", StringType(), nullable=True),
        StructField("work_date", DateType(), nullable=True),
        StructField("hours", DoubleType(), nullable=True),
    ]
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest `employees` and `timesheets` for `batch_date`; return row counts per Bronze table."""
    landing = get_landing_root(landing_root)
    lakehouse = get_lakehouse_root(lakehouse_root)

    def read_employees(path: str) -> DataFrame:
        return (
            spark.read.option("header", "true")
            .option("enforceSchema", "false")  # fail loudly if the header drifts
            .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COL)
            .schema(EMPLOYEES_RAW_SCHEMA)
            .csv(path)
        )

    def read_timesheets(path: str) -> DataFrame:
        return spark.read.schema(TIMESHEETS_RAW_SCHEMA).parquet(path)

    common = dict(batch_date=batch_date, landing_root=landing, lakehouse_root=lakehouse)
    return {
        "employees": ingest_daily_file(
            spark, dataset="employees", filename="part-000.csv", read_fn=read_employees, **common
        ),
        "timesheets": ingest_daily_file(
            spark,
            dataset="timesheets",
            filename="part-000.parquet",
            read_fn=read_timesheets,
            **common,
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest HR datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-hr")
    try:
        counts = run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
        print(f"Bronze HR ingest batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
