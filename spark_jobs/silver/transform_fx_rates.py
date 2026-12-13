"""Silver FX rates: forward-fill daily rates over a calendar spine.

Reads bronze/fx_rates and writes silver/silver_fx_rates_daily for one batch date (6 pairs per day).
Weekend and holiday days take the last known rate (LOCF) and are flagged `is_forward_filled`.
Only rates dated on or before the batch date are used, so nothing leaks from the future.

Rows of the batch that cannot be used go to silver_quarantine/fx_rates with `dq_reasons`:
`malformed_record`, `invalid_date` (`rate_date` not `YYYY-MM-DD`), `invalid_rate` (missing,
non-numeric, NaN, infinite or <= 0) and `duplicate_fx_rate` (an extra copy of the same date and
pair). When a day's rate is quarantined, forward-fill gives that pair the previous rate; the
`fx_bad_rates` and `missing_weekday_rate` WARNs make that visible. A pair with no usable rate at all
fails the `expected_pairs` ERROR check.
Reference: docs/STUDENT_ASSIGNMENT.md (Sections 3.4, 4.2.B.3) and docs/SANITY_CHECKS.md.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import row_count_record
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import replace_partition, validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.crm_checks import build_result, quarantine_ratio_result
from spark_jobs.silver.finance_common import (
    EXPECTED_FX_PAIRS,
    is_corrupt,
    is_finite,
    parse_iso_date,
    row_hash,
    schema_result,
    unique_key_violations,
)

FX_RATES_SILVER = "silver_fx_rates_daily"
QUARANTINE_NAME = "fx_rates"
PAIR = ["currency_from", "currency_to"]
EXPECTED_SCHEMA = {
    "calendar_date": "date",
    "currency_from": "string",
    "currency_to": "string",
    "rate": "double",
    "rate_source_date": "date",
    "is_forward_filled": "boolean",
    "_batch_date": "date",
}


def _checked(bronze: DataFrame) -> DataFrame:
    """Bronze rows with `dq_reasons` for malformed/invalid rates and their dedup rank."""
    rate = F.col("rate").cast("double")
    reasons = F.array_compact(
        F.array(
            F.when(is_corrupt(bronze), F.lit("malformed_record")),
            F.when(parse_iso_date(F.col("rate_date")).isNull(), F.lit("invalid_date")),
            F.when(~is_finite(rate) | (rate <= 0), F.lit("invalid_rate")),
        )
    )
    # Latest ingest wins; the row hash breaks the tie between copies from the same file and load.
    latest_first = Window.partitionBy("rate_date", *PAIR, "_valid").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc(), F.col("_row_hash").desc()
    )
    return (
        bronze.withColumn("dq_reasons", reasons)
        .withColumn("_valid", F.size("dq_reasons") == 0)
        .withColumn("_row_hash", row_hash("rate_date", *PAIR, "rate"))
        .withColumn("_rn", F.row_number().over(latest_first))
    )


def split_fx_batch(bronze: DataFrame, batch_date: str) -> tuple[DataFrame, DataFrame]:
    """Split the batch's Bronze rows into (usable unique rows, quarantine rows)."""
    as_of = F.to_date(F.lit(validate_batch_date(batch_date)))
    checked = _checked(bronze.where(F.col("_batch_date") == as_of))
    reasons = F.when(
        F.col("_valid") & (F.col("_rn") > 1), F.array(F.lit("duplicate_fx_rate"))
    ).otherwise(F.col("dq_reasons"))
    checked = checked.withColumn("dq_reasons", reasons)
    helper = ["_valid", "_row_hash", "_rn"]
    usable = checked.where(F.size("dq_reasons") == 0).drop(*helper)
    quarantine = (
        checked.where(F.size("dq_reasons") > 0).drop(*helper).withColumn("_batch_date", as_of)
    )
    return usable, quarantine


def build_fx_quarantine(bronze: DataFrame, batch_date: str) -> DataFrame:
    """Unusable rows of this batch, each with `dq_reasons` (array<string>)."""
    return split_fx_batch(bronze, batch_date)[1]


def build_fx_rates_daily(bronze: DataFrame, batch_date: str) -> DataFrame:
    """One row per currency pair for `batch_date`, forward-filled from the latest earlier rate."""
    as_of = F.to_date(F.lit(batch_date))
    # Only batches delivered up to this date: a re-run never sees a later correction.
    checked = _checked(bronze.where(F.col("_batch_date") <= as_of))
    rates = checked.where(F.col("_valid") & (F.col("_rn") == 1)).select(
        parse_iso_date(F.col("rate_date")).alias("calendar_date"),
        *PAIR,
        F.col("rate").cast("double").alias("rate_raw"),
    )
    rates = rates.where(F.col("calendar_date") <= as_of)

    start = rates.agg(F.min("calendar_date")).first()[0]
    if start is None:
        raise ValueError("bronze fx_rates has no usable rows on or before the batch date")

    days = bronze.sparkSession.range(1).select(
        F.explode(F.sequence(F.lit(start), as_of)).alias("calendar_date")
    )
    spine = rates.select(*PAIR).distinct().crossJoin(days)
    joined = spine.join(rates, on=["calendar_date", *PAIR], how="left")

    window = (
        Window.partitionBy(*PAIR)
        .orderBy("calendar_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    filled = joined.select(
        "calendar_date",
        *PAIR,
        F.last("rate_raw", ignorenulls=True).over(window).alias("rate"),
        F.last(F.when(F.col("rate_raw").isNotNull(), F.col("calendar_date")), ignorenulls=True)
        .over(window)
        .alias("rate_source_date"),
    )
    return (
        filled.where(F.col("calendar_date") == as_of)
        .withColumn("is_forward_filled", F.col("rate_source_date") != F.col("calendar_date"))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .select(*EXPECTED_SCHEMA)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or str(uuid.uuid4())
    bronze = spark.read.format("delta").load(join_path(root, "bronze", "fx_rates"))

    read_count = bronze.where(F.col("_batch_date") == F.to_date(F.lit(batch_date))).count()
    usable, quarantine = split_fx_batch(bronze, batch_date)
    usable_count, quarantined_count = usable.count(), quarantine.count()
    out = build_fx_rates_daily(bronze, batch_date).cache()
    out_count = out.count()

    present = {
        (r["currency_from"], r["currency_to"]) for r in out.where("rate IS NOT NULL").collect()
    }
    missing_pairs = len(set(EXPECTED_FX_PAIRS) - present)
    is_weekday = date.fromisoformat(batch_date).weekday() < 5
    filled_on_weekday = out.where("is_forward_filled").count() if is_weekday else 0
    info = {"run_id": run_id, "batch_date": batch_date, "table_name": FX_RATES_SILVER}
    results = [
        row_count_record(out, layer="silver", **info),
        schema_result(out, EXPECTED_SCHEMA, **info),
        check_not_null(out, "rate", layer="silver", **info),
        build_result(
            "unique_date_pair",
            "ERROR",
            unique_key_violations(out, "calendar_date", *PAIR),
            out_count,
            **info,
        ),
        build_result("expected_pairs", "ERROR", missing_pairs, len(EXPECTED_FX_PAIRS), **info),
        build_result(
            "row_reconciliation",
            "ERROR",
            abs(read_count - usable_count - quarantined_count),
            read_count,
            **info,
        ),
        quarantine_ratio_result(quarantined_count, read_count, **info),
        # Each quarantined rate means that pair's day falls back to an older rate: never silent.
        build_result("fx_bad_rates", "WARN", quarantined_count, read_count, **info),
        build_result("missing_weekday_rate", "WARN", filled_on_weekday, out_count, **info),
    ]

    # Quarantine and audit first, then the gate, then Silver: a failed gate leaves Silver as it was.
    replace_partition(
        spark, quarantine, join_path(root, "silver_quarantine", QUARANTINE_NAME), batch_date
    )
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    replace_partition(spark, out, join_path(root, "silver", FX_RATES_SILVER), batch_date)
    out.unpersist()

    print(f"{FX_RATES_SILVER} {batch_date}: {out_count} rows, {quarantined_count} quarantined")
    return {"read": read_count, "rows": out_count, "quarantined": quarantined_count}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_fx_rates_daily for one batch date.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
