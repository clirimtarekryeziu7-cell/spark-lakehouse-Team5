"""Bronze ingestion for the Finance datasets: fx_rates, invoices, expenses.

Raw values are kept as they are: dates stay strings, nothing is cleaned or
deduplicated here. Metadata columns: _batch_date, _ingested_at, _source_file.
Re-running a batch_date replaces only that partition (idempotent).
"""

from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

FX_RATES_RAW_SCHEMA = StructType(
    [
        StructField("rate_date", StringType(), True),
        StructField("currency_from", StringType(), True),
        StructField("currency_to", StringType(), True),
        StructField("rate", DoubleType(), True),
    ]
)

INVOICES_RAW_SCHEMA = StructType(
    [
        StructField("inv_id", StringType(), True),
        StructField("client_id", StringType(), True),
        StructField("project_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("issued_at", StringType(), True),
        StructField("paid_at", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

EXPENSES_RAW_SCHEMA = StructType(
    [
        StructField("exp_id", StringType(), True),
        StructField("department", StringType(), True),
        StructField("category", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("expense_date", StringType(), True),
    ]
)


def _add_metadata(df: DataFrame, batch_date: str) -> DataFrame:
    return (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


def _write_partition(spark: SparkSession, df: DataFrame, target_path: str, batch_date: str) -> None:
    """Replace only this batch_date's rows; create the table on the first run."""
    if DeltaTable.isDeltaTable(spark, target_path):
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_batch_date = '{batch_date}'")
            .save(target_path)
        )
    else:
        (df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(target_path))


def ingest_fx_rates(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source = join_path(landing_root, "fx_rates", f"date={batch_date}", "part-000.json")
    target = join_path(lakehouse_root, "bronze", "fx_rates")
    try:
        raw = spark.read.option("multiLine", "true").schema(FX_RATES_RAW_SCHEMA).json(source)
    except AnalysisException as exc:
        if "PATH_NOT_FOUND" in str(exc):
            # Weekends have no fx_rates file by design (see assignment 3.4).
            print(f"No fx_rates file for {batch_date} (weekend/holiday), skipping.")
            return
        raise
    _write_partition(spark, _add_metadata(raw, batch_date), target, batch_date)
    print(f"Ingested fx_rates for batch_date={batch_date}")


def ingest_invoices(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source = join_path(landing_root, "invoices", f"date={batch_date}", "part-000.jsonl")
    target = join_path(lakehouse_root, "bronze", "invoices")
    raw = (
        spark.read.option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(INVOICES_RAW_SCHEMA)
        .json(source)
    )
    _write_partition(spark, _add_metadata(raw, batch_date), target, batch_date)
    print(f"Ingested invoices for batch_date={batch_date}")


def ingest_expenses(
    spark: SparkSession,
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> None:
    source = join_path(landing_root, "expenses", f"date={batch_date}", "part-000.csv")
    target = join_path(lakehouse_root, "bronze", "expenses")
    raw = spark.read.option("header", "true").schema(EXPENSES_RAW_SCHEMA).csv(source)
    _write_partition(spark, _add_metadata(raw, batch_date), target, batch_date)
    print(f"Ingested expenses for batch_date={batch_date}")


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    ingest_fx_rates(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_invoices(spark, batch_date, resolved_landing, resolved_lakehouse)
    ingest_expenses(spark, batch_date, resolved_landing, resolved_lakehouse)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest Finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
