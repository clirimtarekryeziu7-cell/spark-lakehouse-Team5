"""Gold point-in-time ML feature table `gold_employee_churn_features` (owner: Hnin).

Grain: `(emp_id, snapshot_wave)`. One snapshot per survey wave (`--cutoff-wave`, default 1):

- **Cut-off** = the day after the wave's last `survey_date` (wave 1 = Jan 9–16 -> day 17,
  2026-01-17). **As-of date** = cut-off − 1. Every feature uses only data dated before the
  cut-off, so wave 1 rows train/validate on the 200 days and later waves can be scored
  out-of-time on the holdout.
- **Population** = employees active on the as-of date (SCD2 version valid that day).
- **Features** (as of the as-of date): `department`, `seniority_level`, `work_mode`,
  `distance_km`, `manager_id`, `hourly_rate_eur`, `compa_ratio` (rate ÷ median rate of active
  peers in the same department × seniority), `tenure_years`, `months_since_promotion`
  (since `hire_date` if never promoted); from valid `silver_timesheets` worked *and* delivered
  before the cut-off: `days_worked`, `total_hours`, `avg_daily_hours`, `weekend_days_worked`;
  the wave's `enps_score` / `enps_category` and Q02–Q10 scores, also answered *and* delivered
  before the cut-off. `responded_wave` = has a valid
  eNPS response; Q scores can be present without it (response quarantined only for its eNPS).
- **Label** `churned_within_quarter` = 1 if the employee departs on or before cut-off + 89 days
  (the population was active on the as-of date, so this is the 90-day window), 0 if not,
  **NULL while those 90 days aren't fully in the data** (`label_observed`, from the latest
  `silver_timesheets` batch, not the run's `batch_date`), so "unobserved" is never "stayed".

Writes `gold/gold_employee_churn_features` partitioned by `snapshot_wave` (atomic replaceWhere
on that wave). A wave that isn't in Silver yet (or no survey table at all) is a no-op.
"""

from __future__ import annotations

import argparse
import logging
import uuid

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.checks import check_expected_schema, check_rate, check_unique_key, row_count_record
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.gold.hr_common import (
    ATTRITION_WINDOW_DAYS,
    DRIVER_QUESTIONS,
    data_through,
    departures,
    employees_as_of,
    surveys_ready,
    wave_windows,
    with_compa_ratio,
)

logger = logging.getLogger(__name__)

TABLE_NAME = "gold_employee_churn_features"
LABEL_HORIZON_DAYS = ATTRITION_WINDOW_DAYS  # "within quarter"

GOLD_EMPLOYEE_CHURN_FEATURES_SCHEMA = StructType(
    [
        StructField("emp_id", StringType()),
        StructField("snapshot_wave", IntegerType()),
        StructField("cutoff_date", DateType()),
        StructField("as_of_date", DateType()),
        StructField("department", StringType()),
        StructField("seniority_level", StringType()),
        StructField("work_mode", StringType()),
        StructField("distance_km", DoubleType()),
        StructField("manager_id", StringType()),
        StructField("hourly_rate_eur", DoubleType()),
        StructField("peer_median_rate_eur", DoubleType()),
        StructField("compa_ratio", DoubleType()),
        StructField("tenure_years", DoubleType()),
        StructField("months_since_promotion", DoubleType()),
        StructField("days_worked", LongType()),
        StructField("total_hours", DoubleType()),
        StructField("avg_daily_hours", DoubleType()),
        StructField("weekend_days_worked", LongType()),
        StructField("responded_wave", BooleanType()),
        StructField("enps_score", IntegerType()),
        StructField("enps_category", StringType()),
        *[StructField(f"{q.lower()}_score", DoubleType()) for q in DRIVER_QUESTIONS],
        StructField("churned_within_quarter", IntegerType()),
        StructField("churn_type", StringType()),
        StructField("label_horizon_end", DateType()),
        StructField("label_observed", BooleanType()),
        StructField("_gold_updated_at", TimestampType()),
    ]
)


def build(
    spark: SparkSession,
    *,
    wave: int,
    cutoff_date: str,
    through: str | None,
    scd2: DataFrame,
    timesheets: DataFrame,
    responses: DataFrame,
    answers: DataFrame,
) -> DataFrame:
    cutoff = F.to_date(F.lit(cutoff_date))
    as_of = F.date_sub(cutoff, 1)
    anchor = spark.range(1).select(as_of.alias("as_of_date"))

    population = with_compa_ratio(
        employees_as_of(scd2, anchor, "as_of_date", per_employee=False).filter(F.col("is_active")),
        [],
    )

    # Dated *and* delivered before the cut-off, for timesheets and surveys alike: a late-arriving
    # row for an early date would not have been known at prediction time.
    delivered = F.col("_batch_date") < cutoff
    ts = (
        timesheets.filter((F.col("work_date") < cutoff) & delivered)
        .groupBy("emp_id")
        .agg(
            F.countDistinct("work_date").alias("days_worked"),
            F.round(F.sum("hours"), 2).alias("total_hours"),
            F.countDistinct(F.when(F.dayofweek("work_date").isin(1, 7), F.col("work_date"))).alias(
                "weekend_days_worked"
            ),
        )
    )

    wave_resp = responses.filter(
        (F.col("survey_wave") == wave) & (F.col("survey_date") < cutoff) & delivered
    ).select("emp_id", "enps_score", "enps_category")
    wave_answers = (
        answers.filter(
            (F.col("survey_wave") == wave)
            & (F.col("survey_date") < cutoff)
            & delivered
            & F.col("question_id").isin(*DRIVER_QUESTIONS)
        )
        .groupBy("emp_id")
        .pivot("question_id", list(DRIVER_QUESTIONS))
        # One answer per (employee, question) normally; max() keeps it deterministic if not
        # (the unique (emp_id, snapshot_wave) check fails on duplicate responses anyway).
        .agg(F.max("numeric_score"))
    )
    for q in DRIVER_QUESTIONS:
        wave_answers = wave_answers.withColumnRenamed(q, f"{q.lower()}_score")

    horizon_end = F.date_add(cutoff, LABEL_HORIZON_DAYS - 1)  # last day of the window
    # The population was active on the as-of date, so any departure up to the horizon end is a
    # churn in the window (incl. a termination later backdated to before the cut-off).
    churned = F.col("departure_date") <= horizon_end
    observed = F.coalesce(F.to_date(F.lit(through)) >= horizon_end, F.lit(False))
    out = (
        population.join(ts, "emp_id", "left")
        .join(wave_resp, "emp_id", "left")
        .join(wave_answers, "emp_id", "left")
        .join(departures(scd2), "emp_id", "left")
        .withColumn("snapshot_wave", F.lit(wave))
        .withColumn("cutoff_date", cutoff)
        .withColumn(
            "tenure_years", F.round(F.datediff("as_of_date", "hire_date") / F.lit(365.25), 3)
        )
        .withColumn(
            "months_since_promotion",
            F.round(
                F.months_between("as_of_date", F.coalesce("last_promotion_date", "hire_date")), 2
            ),
        )
        .withColumn("days_worked", F.coalesce("days_worked", F.lit(0)))
        .withColumn("total_hours", F.coalesce("total_hours", F.lit(0.0)))
        .withColumn("weekend_days_worked", F.coalesce("weekend_days_worked", F.lit(0)))
        .withColumn(
            "avg_daily_hours",
            F.when(
                F.col("days_worked") > 0, F.round(F.col("total_hours") / F.col("days_worked"), 3)
            ),
        )
        .withColumn("responded_wave", F.col("enps_score").isNotNull())
        # Label: 1 as soon as the departure is known; 0 only once the window is fully observed.
        .withColumn(
            "churned_within_quarter",
            F.when(churned, F.lit(1)).when(observed, F.lit(0)),
        )
        .withColumn("churn_type", F.when(churned, F.col("departure_type")))
        .withColumn("label_horizon_end", horizon_end)
        .withColumn("label_observed", observed)
        .withColumn("_gold_updated_at", F.current_timestamp())
    )
    return out.select(
        *[
            F.col(f.name).cast(f.dataType).alias(f.name)
            for f in GOLD_EMPLOYEE_CHURN_FEATURES_SCHEMA.fields
        ]
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    cutoff_wave: int = 1,
) -> dict[str, int]:
    """Build the `snapshot_wave = cutoff_wave` partition; return row counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    if not surveys_ready(spark, lakehouse):
        logger.info(
            "%s batch_date=%s: no survey wave yet; nothing to build.", TABLE_NAME, batch_date
        )
        return {"rows": 0}
    load = lambda *p: spark.read.format("delta").load(join_path(lakehouse, *p))  # noqa: E731
    target = join_path(lakehouse, "gold", TABLE_NAME)

    responses = load("silver", "silver_survey_responses")
    window = wave_windows(responses).filter(F.col("survey_wave") == cutoff_wave).first()
    if window is None:
        logger.info("Wave %s not in silver_survey_responses yet; nothing to build.", cutoff_wave)
        return {"rows": 0}
    cutoff_date = F.date_add(F.lit(window["wave_end"]), 1)
    cutoff_iso = spark.range(1).select(cutoff_date.cast("string")).first()[0]

    scd2 = load("silver", "silver_employees_scd2")
    timesheets = load("silver", "silver_timesheets")
    answers = load("silver", "silver_survey_answers")
    gold = build(
        spark,
        wave=cutoff_wave,
        cutoff_date=cutoff_iso,
        through=data_through(timesheets),
        scd2=scd2,
        timesheets=timesheets,
        responses=responses,
        answers=answers,
    ).cache()
    try:
        cutoff = F.to_date(F.lit(cutoff_iso))
        active = (
            employees_as_of(
                scd2,
                spark.range(1).select(F.date_sub(cutoff, 1).alias("d")),
                "d",
                per_employee=False,
            )
            .filter(F.col("is_active"))
            .count()
        )
        # Leakage is prevented by construction (every input is filtered `< cut-off`, attributes
        # come from the version valid on the as-of date); the test suite proves it by adding
        # post-cut-off data and checking that no feature changes. This guard catches a broken
        # cut-off / as-of computation.
        leaked = gold.filter(F.col("as_of_date") >= F.col("cutoff_date")).count()
        common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="gold")
        rows = gold.count()
        results = [
            check_expected_schema(
                gold, GOLD_EMPLOYEE_CHURN_FEATURES_SCHEMA, table_name=TABLE_NAME, **common
            ),
            check_not_null(gold, "emp_id", table_name=TABLE_NAME, **common),
            check_unique_key(gold, ["emp_id", "snapshot_wave"], table_name=TABLE_NAME, **common),
            check_rate(
                abs(rows - active),
                active,
                check_name="population_reconciliation",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            check_rate(
                leaked,
                rows,
                check_name="no_feature_leakage",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            check_rate(
                gold.filter(F.col("compa_ratio").isNull()).count(),
                rows,
                check_name="compa_ratio_not_null",
                table_name=TABLE_NAME,
                **common,
            ),
            row_count_record(gold, table_name=TABLE_NAME, **common),
        ]
        write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
        enforce_dq_gate(results)

        writer = gold.write.format("delta").partitionBy("snapshot_wave").mode("overwrite")
        if DeltaTable.isDeltaTable(spark, target):
            writer = writer.option("replaceWhere", f"snapshot_wave = {int(cutoff_wave)}")
        writer.save(target)
        counts = {
            "rows": rows,
            "responded": gold.filter("responded_wave").count(),
            "churned": gold.filter("churned_within_quarter = 1").count(),
            "label_unobserved": gold.filter("churned_within_quarter IS NULL").count(),
        }
        logger.info("%s wave=%s cutoff=%s: %s", TABLE_NAME, cutoff_wave, cutoff_iso, counts)
        return counts
    finally:
        gold.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--cutoff-wave", type=int, default=1, help="Survey wave the snapshot is cut after."
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id, args.cutoff_wave)
        print(f"{TABLE_NAME} batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
