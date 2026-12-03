"""Silver FX rates: forward-fill daily rates over a calendar spine.

Reads bronze/fx_rates and writes silver/silver_fx_rates_daily for one batch date.
Weekend and holiday days take the last known rate (LOCF).
Reference: docs/STUDENT_ASSIGNMENT.md (Sections 3.4, 4.2.B.3) and docs/SANITY_CHECKS.md.
"""

import argparse

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from spark_jobs.common.io import replace_partition, validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

FX_RATES_SILVER = "silver_fx_rates_daily"


def build_fx_rates_daily(bronze: DataFrame, batch_date: str) -> DataFrame:
    as_of = F.to_date(F.lit(batch_date))
    rates = (
        bronze.select(
            F.to_date("rate_date").alias("calendar_date"),
            F.col("currency_from"),
            F.col("currency_to"),
            F.col("rate").cast("double").alias("rate_raw"),
        )
        .where(F.col("calendar_date") <= as_of)
        .dropDuplicates(["calendar_date", "currency_from", "currency_to"])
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
    bronze = spark.read.format("delta").load(join_path(root, "bronze", "fx_rates"))
    out = build_fx_rates_daily(bronze, batch_date)
    replace_partition(spark, out, join_path(root, "silver", FX_RATES_SILVER), batch_date)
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
