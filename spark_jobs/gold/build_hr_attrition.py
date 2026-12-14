"""Gold mart `gold_hr_attrition` for dashboard view 2 (owner: Hnin).

Grain: `(department, work_mode, compa_ratio_bucket, survey_wave)`. For each survey wave:
- population = employees active on the wave's first day, with their attributes and
  `compa_ratio` (rate ÷ median rate of active peers in the same department × seniority) as of
  that day; buckets `below_0.90`, `0.90-1.10`, `above_1.10`;
- terminations = those who depart before `wave_start + 90 days` (incl. departures backdated to
  before the wave), split voluntary / involuntary; rates = terminations ÷ headcount (0–1);
- `attrition_window_complete` is false while the data (latest `silver_timesheets` batch, not the
  run's `batch_date`) hasn't reached the window's last day.

Full recompute from `silver_employees_scd2` + `silver_survey_responses` (wave windows), overwrite.
Before the first survey wave the job is a no-op.
"""

from __future__ import annotations

import argparse
import logging
import uuid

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
from dq.framework import enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.gold.hr_common import (
    ATTRITION_WINDOW_DAYS,
    compa_bucket,
    data_through,
    departures,
    employees_as_of,
    not_empty_checks,
    surveys_ready,
    wave_windows,
    with_compa_ratio,
)

logger = logging.getLogger(__name__)

TABLE_NAME = "gold_hr_attrition"
CELL = ["department", "work_mode", "compa_ratio_bucket", "survey_wave"]

GOLD_HR_ATTRITION_SCHEMA = StructType(
    [
        StructField("department", StringType()),
        StructField("work_mode", StringType()),
        StructField("compa_ratio_bucket", StringType()),
        StructField("survey_wave", IntegerType()),
        StructField("wave_start", DateType()),
        StructField("headcount", LongType()),
        StructField("avg_compa_ratio", DoubleType()),
        StructField("voluntary_terminations", LongType()),
        StructField("involuntary_terminations", LongType()),
        StructField("voluntary_attrition_rate", DoubleType()),
        StructField("involuntary_attrition_rate", DoubleType()),
        StructField("total_attrition_rate", DoubleType()),
        StructField("attrition_window_end", DateType()),
        StructField("attrition_window_complete", BooleanType()),
        StructField("_gold_updated_at", TimestampType()),
    ]
)


def build(responses: DataFrame, scd2: DataFrame, through: str | None) -> DataFrame:
    """`through` = last day with data (`hr_common.data_through`); drives the completeness flag."""
    waves = wave_windows(responses).select("survey_wave", "wave_start")
    active = employees_as_of(scd2, waves, "wave_start", per_employee=False).filter(
        F.col("is_active")
    )
    population = with_compa_ratio(active, ["survey_wave"]).withColumn(
        "compa_ratio_bucket", compa_bucket(F.col("compa_ratio"))
    )
    window_end = F.date_add(F.col("wave_start"), ATTRITION_WINDOW_DAYS)
    # Population = active on wave_start, so any departure before the window end counts (incl.
    # a termination later backdated to before wave_start).
    in_window = F.col("departure_date") < window_end
    vol = in_window & (F.col("departure_type") == "voluntary")
    invol = in_window & (F.col("departure_type") == "involuntary")
    agg = (
        population.join(departures(scd2), "emp_id", "left")
        .groupBy(*CELL, "wave_start")
        .agg(
            F.count(F.lit(1)).alias("headcount"),
            F.round(F.avg("compa_ratio"), 4).alias("avg_compa_ratio"),
            F.sum(F.when(vol, 1).otherwise(0)).alias("voluntary_terminations"),
            F.sum(F.when(invol, 1).otherwise(0)).alias("involuntary_terminations"),
        )
    )
    rate = lambda c: F.round(F.col(c) / F.col("headcount"), 4)  # noqa: E731
    out = (
        agg.withColumn("voluntary_attrition_rate", rate("voluntary_terminations"))
        .withColumn("involuntary_attrition_rate", rate("involuntary_terminations"))
        .withColumn(
            "total_attrition_rate",
            F.round(
                (F.col("voluntary_terminations") + F.col("involuntary_terminations"))
                / F.col("headcount"),
                4,
            ),
        )
        .withColumn("attrition_window_end", F.date_sub(window_end, 1))
        .withColumn(
            "attrition_window_complete",
            F.coalesce(F.to_date(F.lit(through)) >= F.col("attrition_window_end"), F.lit(False)),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )
    return out.select(
        *[F.col(f.name).cast(f.dataType).alias(f.name) for f in GOLD_HR_ATTRITION_SCHEMA.fields]
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_hr_attrition`; return row counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    if not surveys_ready(spark, lakehouse, batch_date):
        logger.info(
            "%s batch_date=%s: no survey wave yet; nothing to build.", TABLE_NAME, batch_date
        )
        return {"rows": 0}
    load = lambda *p: spark.read.format("delta").load(join_path(lakehouse, *p))  # noqa: E731

    responses = load("silver", "silver_survey_responses")
    scd2 = load("silver", "silver_employees_scd2")
    timesheets = load("silver", "silver_timesheets")
    gold = build(responses, scd2, data_through(timesheets)).cache()
    try:
        rows = gold.count()
        common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="gold")
        results = [
            *not_empty_checks(
                {"responses": responses, "employees": scd2, "timesheets": timesheets},
                table_name=TABLE_NAME,
                **common,
            ),
            # Also when the inputs have rows but nobody is active on any wave's first day.
            check_rate(
                int(rows == 0),
                1,
                check_name="output_not_empty",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            check_expected_schema(gold, GOLD_HR_ATTRITION_SCHEMA, table_name=TABLE_NAME, **common),
            check_unique_key(gold, CELL, table_name=TABLE_NAME, **common),
            check_rate(
                gold.filter(F.col("compa_ratio_bucket").isNull()).count(),
                rows,
                check_name="compa_bucket_not_null",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            check_rate(
                gold.filter(~F.col("total_attrition_rate").between(0, 1)).count(),
                rows,
                check_name="attrition_rate_in_range",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            row_count_record(gold, table_name=TABLE_NAME, **common),
        ]
        write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
        enforce_dq_gate(results)
        gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            join_path(lakehouse, "gold", TABLE_NAME)
        )
        counts = {"rows": rows}
        logger.info("%s batch_date=%s: %s", TABLE_NAME, batch_date, counts)
        return counts
    finally:
        gold.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_attrition.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-attrition")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"{TABLE_NAME} batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
