"""Gold mart `gold_hr_enps_analytics` (owner: Hnin).

Grain: `(department, seniority_level, work_mode, survey_wave)`. Full recompute from Silver and
overwrite (small table; re-running any `batch_date` gives the same result for the same data).
Before the first survey wave the job is a no-op.

Metrics (definitions in `spark_jobs/gold/hr_common.py` and `docs/architecture.md` §2.3):
- `respondent_count`, `promoter_count`, `passive_count`, `detractor_count` and `enps_score`
  = (% promoters − % detractors) × 100, from valid `silver_survey_responses`. Each respondent is
  placed in the cell of the employee version valid on their `survey_date`. An employee with two
  responses in a wave counts once, with the latest (`hr_common.one_survey_per_wave`; WARN).
- `avg_q02` … `avg_q10`: mean `numeric_score` per driver question over valid
  `silver_survey_answers` (incl. answers whose response was quarantined only for its eNPS value),
  cell taken on the answer's `survey_date`; `n_q02` … `n_q10` = answers behind
  each average (roll cells up as Σ(avg × n) ÷ Σ n).
- `headcount` = active employees on the wave's first day (cell as of that day);
  `voluntary_terminations` / `involuntary_terminations` = those of them who depart before
  `wave_start + 90 days`; `*_attrition_rate` = terminations ÷ headcount (0–1).
  `attrition_window_complete` is false while the data (latest `silver_timesheets` batch, not the
  run's `batch_date`) hasn't reached the window's last day.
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
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.gold.hr_common import (
    ATTRITION_WINDOW_DAYS,
    DRIVER_QUESTIONS,
    data_through,
    departures,
    employees_as_of,
    enps_from_counts,
    not_empty_checks,
    one_survey_per_wave,
    repeat_respondents,
    surveys_ready,
    wave_windows,
)

logger = logging.getLogger(__name__)

TABLE_NAME = "gold_hr_enps_analytics"
CELL = ["department", "seniority_level", "work_mode", "survey_wave"]

GOLD_HR_ENPS_ANALYTICS_SCHEMA = StructType(
    [
        StructField("department", StringType()),
        StructField("seniority_level", StringType()),
        StructField("work_mode", StringType()),
        StructField("survey_wave", IntegerType()),
        StructField("wave_start", DateType()),
        StructField("wave_end", DateType()),
        StructField("respondent_count", LongType()),
        StructField("promoter_count", LongType()),
        StructField("passive_count", LongType()),
        StructField("detractor_count", LongType()),
        StructField("enps_score", DoubleType()),
        *[StructField(f"avg_{q.lower()}", DoubleType()) for q in DRIVER_QUESTIONS],
        # Answers behind each average, so the dashboard can roll cells up with correct weights.
        *[StructField(f"n_{q.lower()}", LongType()) for q in DRIVER_QUESTIONS],
        StructField("headcount", LongType()),
        StructField("voluntary_terminations", LongType()),
        StructField("involuntary_terminations", LongType()),
        StructField("voluntary_attrition_rate", DoubleType()),
        StructField("involuntary_attrition_rate", DoubleType()),
        StructField("attrition_window_end", DateType()),
        StructField("attrition_window_complete", BooleanType()),
        StructField("_gold_updated_at", TimestampType()),
    ]
)


def survey_metrics(responses: DataFrame, scd2: DataFrame) -> DataFrame:
    placed = employees_as_of(
        scd2,
        responses.select("emp_id", "survey_wave", "survey_date", "enps_category"),
        "survey_date",
    )
    return placed.groupBy(*CELL).agg(
        F.count(F.lit(1)).alias("respondent_count"),
        F.sum(F.when(F.col("enps_category") == "Promoter", 1).otherwise(0))
        .cast("long")
        .alias("promoter_count"),
        F.sum(F.when(F.col("enps_category") == "Passive", 1).otherwise(0))
        .cast("long")
        .alias("passive_count"),
        F.sum(F.when(F.col("enps_category") == "Detractor", 1).otherwise(0))
        .cast("long")
        .alias("detractor_count"),
    )


def driver_metrics(answers: DataFrame, scd2: DataFrame) -> DataFrame:
    drivers = answers.filter(F.col("question_id").isin(*DRIVER_QUESTIONS)).select(
        "emp_id",
        "survey_wave",
        "question_id",
        "numeric_score",
        "survey_date",
    )
    placed = employees_as_of(scd2, drivers, "survey_date")
    pivoted = (
        placed.groupBy(*CELL)
        .pivot("question_id", list(DRIVER_QUESTIONS))
        .agg(
            F.round(F.avg("numeric_score"), 3).alias("avg"),
            F.count("numeric_score").alias("n"),
        )
    )
    for q in DRIVER_QUESTIONS:
        pivoted = pivoted.withColumnRenamed(f"{q}_avg", f"avg_{q.lower()}").withColumnRenamed(
            f"{q}_n", f"n_{q.lower()}"
        )
    return pivoted


def attrition_metrics(waves: DataFrame, scd2: DataFrame) -> DataFrame:
    headcount = employees_as_of(
        scd2, waves.select("survey_wave", "wave_start"), "wave_start", per_employee=False
    ).filter(F.col("is_active"))
    window_end = F.date_add(F.col("wave_start"), ATTRITION_WINDOW_DAYS)
    # Headcount = active on wave_start, so any departure before the window end counts (incl. a
    # termination later backdated to before wave_start).
    in_window = F.col("departure_date") < window_end
    joined = headcount.join(departures(scd2), "emp_id", "left")
    return joined.groupBy(*CELL).agg(
        F.count(F.lit(1)).alias("headcount"),
        F.sum(F.when(in_window & (F.col("departure_type") == "voluntary"), 1).otherwise(0))
        .cast("long")
        .alias("voluntary_terminations"),
        F.sum(F.when(in_window & (F.col("departure_type") == "involuntary"), 1).otherwise(0))
        .cast("long")
        .alias("involuntary_terminations"),
    )


def build(
    responses: DataFrame,
    answers: DataFrame,
    scd2: DataFrame,
    waves: DataFrame,
    through: str | None,
) -> DataFrame:
    """`waves` = `wave_windows` of all responses, as in the other marts.

    `through` = last day with data (`hr_common.data_through`); drives the completeness flag.
    """
    cells = (
        attrition_metrics(waves, scd2)
        .join(survey_metrics(responses, scd2), CELL, "full_outer")
        .join(driver_metrics(answers, scd2), CELL, "full_outer")
        .join(waves, "survey_wave")
    )
    zero = F.lit(0).cast("long")
    window_end = F.date_add(F.col("wave_start"), ATTRITION_WINDOW_DAYS)
    out = (
        cells.withColumn("respondent_count", F.coalesce("respondent_count", zero))
        .withColumn("promoter_count", F.coalesce("promoter_count", zero))
        .withColumn("passive_count", F.coalesce("passive_count", zero))
        .withColumn("detractor_count", F.coalesce("detractor_count", zero))
        .withColumn("headcount", F.coalesce("headcount", zero))
        .withColumn("voluntary_terminations", F.coalesce("voluntary_terminations", zero))
        .withColumn("involuntary_terminations", F.coalesce("involuntary_terminations", zero))
        .select(
            "*",
            *[F.coalesce(f"n_{q.lower()}", zero).alias(f"_n_{q}") for q in DRIVER_QUESTIONS],
        )
        .drop(*[f"n_{q.lower()}" for q in DRIVER_QUESTIONS])
        .withColumnsRenamed({f"_n_{q}": f"n_{q.lower()}" for q in DRIVER_QUESTIONS})
        .withColumn(
            "enps_score",
            enps_from_counts(
                F.col("promoter_count"), F.col("detractor_count"), F.col("respondent_count")
            ).cast("double"),
        )
        .withColumn(
            "voluntary_attrition_rate",
            F.when(
                F.col("headcount") > 0,
                F.round(F.col("voluntary_terminations") / F.col("headcount"), 4),
            ),
        )
        .withColumn(
            "involuntary_attrition_rate",
            F.when(
                F.col("headcount") > 0,
                F.round(F.col("involuntary_terminations") / F.col("headcount"), 4),
            ),
        )
        # Exclusive end; the window is fully observed once the data reaches its last day.
        .withColumn("attrition_window_end", F.date_sub(window_end, 1))
        .withColumn(
            "attrition_window_complete",
            F.coalesce(F.to_date(F.lit(through)) >= F.col("attrition_window_end"), F.lit(False)),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )
    return out.select(
        *[
            F.col(f.name).cast(f.dataType).alias(f.name)
            for f in GOLD_HR_ENPS_ANALYTICS_SCHEMA.fields
        ]
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_hr_enps_analytics`; return row counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    if not surveys_ready(spark, lakehouse, batch_date):
        logger.info(
            "%s batch_date=%s: no survey wave yet; nothing to build.", TABLE_NAME, batch_date
        )
        return {"rows": 0, "respondents": 0}
    load = lambda *p: spark.read.format("delta").load(join_path(lakehouse, *p))  # noqa: E731

    responses = load("silver", "silver_survey_responses")
    answers = load("silver", "silver_survey_answers")
    scd2 = load("silver", "silver_employees_scd2")
    timesheets = load("silver", "silver_timesheets")
    through = data_through(timesheets)
    common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="gold")
    inputs = not_empty_checks(
        {"responses": responses, "answers": answers, "employees": scd2, "timesheets": timesheets},
        table_name=TABLE_NAME,
        **common,
    )
    repeated = repeat_respondents(responses, answers)
    waves = wave_windows(responses)
    # Counted on the raw table, so a mistake in `one_survey_per_wave` shows up as well.
    respondents_in = responses.select("emp_id", "survey_wave").distinct().count()
    responses, answers = one_survey_per_wave(responses, answers)
    gold = build(responses, answers, scd2, waves, through).cache()
    try:
        respondents_out = gold.agg(F.coalesce(F.sum("respondent_count"), F.lit(0))).first()[0]
        drivers_in = answers.filter(F.col("question_id").isin(*DRIVER_QUESTIONS)).count()
        drivers_out = gold.agg(
            F.coalesce(sum(F.sum(f"n_{q.lower()}") for q in DRIVER_QUESTIONS), F.lit(0))
        ).first()[0]
        results = [
            *inputs,
            check_expected_schema(
                gold, GOLD_HR_ENPS_ANALYTICS_SCHEMA, table_name=TABLE_NAME, **common
            ),
            check_not_null(gold, "survey_wave", table_name=TABLE_NAME, **common),
            check_unique_key(gold, CELL, table_name=TABLE_NAME, **common),
            # Every respondent must land in exactly one cell (needs an SCD2 version).
            check_rate(
                abs(respondents_in - int(respondents_out)),
                respondents_in,
                check_name="respondent_reconciliation",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            # Every valid Q02–Q10 answer must count in exactly one cell's average.
            check_rate(
                abs(drivers_in - int(drivers_out)),
                drivers_in,
                check_name="driver_answer_reconciliation",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            # Only the latest survey is used; WARN so that it is visible.
            check_rate(
                repeated,
                respondents_in,
                check_name="one_response_per_emp_per_wave",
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
        counts = {"rows": gold.count(), "respondents": int(respondents_out)}
        logger.info("%s batch_date=%s: %s", TABLE_NAME, batch_date, counts)
        return counts
    finally:
        gold.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-enps-analytics")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"{TABLE_NAME} batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
