"""Silver FX rates: forward-fill daily rates over a calendar spine.

Reads bronze/fx_rates and writes silver/silver_fx_rates_daily for one batch date.
Weekend and holiday days take the last known rate (LOCF).
Unusable rows of the batch go to silver_quarantine/silver_fx_rates_daily with a reason.
Reference: docs/STUDENT_ASSIGNMENT.md (Sections 3.4, 4.2.B.3) and docs/SANITY_CHECKS.md.
"""

import argparse
import uuid

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import replace_partition, validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

FX_RATES_SILVER = "silver_fx_rates_daily"


def _is_usable(bronze: DataFrame) -> Column:
    """True for a well-formed row whose rate is a number."""
    not_corrupt = F.lit(True)
    if "_corrupt_record" in bronze.columns:
        not_corrupt = F.col("_corrupt_record").isNull()
    return not_corrupt & F.col("rate").cast("double").isNotNull()


def build_fx_quarantine(bronze: DataFrame, batch_date: str) -> DataFrame:
    """Unusable rows of this batch, each with a `reason` (for silver_quarantine)."""
    as_of = F.to_date(F.lit(validate_batch_date(batch_date)))
    batch = bronze.where(F.col("_batch_date") == as_of)
    if "_corrupt_record" in bronze.columns:
        corrupt = F.col("_corrupt_record").isNotNull()
    else:
        corrupt = F.lit(False)
    reason = F.when(corrupt, F.lit("malformed_record")).when(
        F.col("rate").cast("double").isNull(), F.lit("invalid_rate")
    )
    return (
        batch.withColumn("reason", reason)
        .where(F.col("reason").isNotNull())
        .withColumn("_batch_date", as_of)
    )


def build_fx_rates_daily(bronze: DataFrame, batch_date: str) -> DataFrame:
    as_of = F.to_date(F.lit(batch_date))
    rates = (
        bronze.where(_is_usable(bronze))
        .select(
            F.to_date("rate_date").alias("calendar_date"),
            F.col("currency_from"),
            F.col("currency_to"),
            F.col("rate").cast("double").alias("rate_raw"),
            F.col("_ingested_at"),
            F.col("_source_file"),
        )
        .where(F.col("calendar_date") <= as_of)
    )

    latest_first = Window.partitionBy("calendar_date", "currency_from", "currency_to").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )
    rates = (
        rates.withColumn("_rn", F.row_number().over(latest_first))
        .where(F.col("_rn") == 1)
        .drop("_rn", "_ingested_at", "_source_file")
    )

    start = rates.agg(F.min("calendar_date")).first()[0]
    if start is None:
        raise ValueError("bronze fx_rates has no rows on or before the batch date")

    days = bronze.sparkSession.range(1).select(
        F.explode(F.sequence(F.lit(start), as_of)).alias("calendar_date")
    )
    pairs = rates.select("currency_from", "currency_to").distinct()
    spine = pairs.crossJoin(days)

    joined = spine.join(
        rates,
        on=["calendar_date", "currency_from", "currency_to"],
        how="left",
    )

    window = (
        Window.partitionBy("currency_from", "currency_to")
        .orderBy("calendar_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    filled = joined.select(
        "calendar_date",
        "currency_from",
        "currency_to",
        F.last("rate_raw", ignorenulls=True).over(window).alias("rate"),
        F.last(
            F.when(F.col("rate_raw").isNotNull(), F.col("calendar_date")),
            ignorenulls=True,
        )
        .over(window)
        .alias("rate_source_date"),
    )

    return (
        filled.where(F.col("calendar_date") == as_of)
        .withColumn("is_forward_filled", F.col("rate_source_date") != F.col("calendar_date"))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .select(
            "calendar_date",
            "currency_from",
            "currency_to",
            "rate",
            "rate_source_date",
            "is_forward_filled",
            "_batch_date",
        )
    )


def run(spark, batch_date, lakehouse_root=None, run_id=None):
    validate_batch_date(batch_date)
    root = lakehouse_root or get_lakehouse_root()
    run_id = run_id or str(uuid.uuid4())
    bronze = spark.read.format("delta").load(join_path(root, "bronze", "fx_rates"))

    quarantine = build_fx_quarantine(bronze, batch_date)
    replace_partition(
        spark, quarantine, join_path(root, "silver_quarantine", FX_RATES_SILVER), batch_date
    )

    out = build_fx_rates_daily(bronze, batch_date)
    replace_partition(spark, out, join_path(root, "silver", FX_RATES_SILVER), batch_date)
    results = [
        check_not_null(
            out,
            "rate",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=FX_RATES_SILVER,
        )
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    print(f"silver_fx_rates_daily {batch_date}: {out.count()} rows")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
        