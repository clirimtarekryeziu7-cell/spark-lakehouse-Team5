"""Shared building blocks for the HR / eNPS Gold marts (owner: Hnin).

All point-in-time logic lives here so the marts agree on definitions:

- **Survey waves** come from `silver_survey_responses`: a wave's window is the first to last
  `survey_date` of the employees' first responses (the wave number itself is parsed from
  `survey_id` in Silver).
- **Employee attributes as of a date** come from the `silver_employees_scd2` version whose
  closed interval `[valid_from, valid_to]` contains that date. Never filter on `is_current`:
  the SCD2 table holds versions up to the latest Bronze date, so that would leak the future.
- **Departure date** = the employee's earliest `termination_date` across versions.
- **Attrition window** for a wave = employees active on `wave_start` who depart before
  `wave_start + 90 days` (a termination backdated before `wave_start` still counts: the person
  was in the headcount). It is *complete* once the data (`data_through`) reaches its last day.
- **One survey per employee and wave**: Silver only WARNs when somebody has two valid responses in
  a wave, so the marts keep the latest one (`one_survey_per_wave`) instead of counting twice.
- **compa_ratio** = `hourly_rate_eur` / exact median `hourly_rate_eur` of the active employees
  in the same `(department, seniority_level)` on the same as-of date.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_rate
from dq.framework import DQCheckResult
from spark_jobs.common.spark_session import join_path

BATCH_DATE = "_batch_date"
ATTRITION_WINDOW_DAYS = 90
# Fewest people a published combination of comment filters may cover; smaller groups lose
# attributes (see `build_survey_comments`).
MIN_COMMENT_GROUP = 5
DRIVER_QUESTIONS = tuple(f"Q{i:02d}" for i in range(2, 11))  # Q02..Q10

COMPA_BUCKETS = (
    ("below_0.90", None, 0.90),
    ("0.90-1.10", 0.90, 1.10),
    ("above_1.10", 1.10, None),
)


def surveys_ready(spark: SparkSession, lakehouse: str, batch_date: str) -> bool:
    """False before the first survey wave, when the HR / eNPS marts have nothing to build.

    Until the first wave (Jan 9) `silver_survey_responses` is missing, or empty if Bronze was
    loaded for later days first. Both are normal while Bronze has no surveys up to `batch_date`.
    If it does have them, the Silver job was skipped (missing table: fail here) or its output is
    lost (empty table: the `input_not_empty` check fails). An empty table without any Bronze
    surveys fails that check too.
    """
    silver = join_path(lakehouse, "silver", "silver_survey_responses")
    bronze = join_path(lakehouse, "bronze", "employee_surveys")
    exists = DeltaTable.isDeltaTable(spark, silver)
    if exists and not spark.read.format("delta").load(silver).isEmpty():
        return True
    if not DeltaTable.isDeltaTable(spark, bronze):
        return exists
    due = F.col(BATCH_DATE) <= F.to_date(F.lit(batch_date))
    if spark.read.format("delta").load(bronze).filter(due).isEmpty():
        return False
    if not exists:
        raise FileNotFoundError(
            "silver_survey_responses is missing but Bronze has surveys: run transform_surveys "
            "before the HR / eNPS Gold marts."
        )
    return True


def not_empty_checks(inputs: dict[str, DataFrame], **common: str) -> list[DQCheckResult]:
    """One ERROR check `input_not_empty_<table>` per Silver input.

    Without it an emptied Silver table passes every other check (0 bad rows of 0) and the mart is
    overwritten with 0 rows.
    """
    return [
        check_rate(
            int(df.isEmpty()),
            1,
            check_name=f"input_not_empty_{name}",
            severity="ERROR",
            **common,
        )
        for name, df in inputs.items()
    ]


def repeat_respondents(responses: DataFrame, answers: DataFrame) -> int:
    """Employee-waves with more than one survey (or one survey delivered in several batches)."""
    survey = ["emp_id", "survey_wave", "survey_id", BATCH_DATE]
    surveys = responses.select(*survey).unionByName(answers.select(*survey)).distinct()
    return surveys.groupBy("emp_id", "survey_wave").count().filter("count > 1").count()


def one_survey_per_wave(responses: DataFrame, answers: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Keep one survey per `(emp_id, survey_wave)`: one response and the answers that belong to it.

    - The response with the latest `submitted_at` wins (ties: later `survey_date`, later batch,
      higher `survey_id`).
    - Answers follow that response. If the employee has no valid response in the wave (quarantined
      only for its eNPS), the answers of their latest survey are kept.
    - If a `survey_id` was delivered in several batches, the answers come from the latest batch.

    For features, filter to what was known at the cut-off first and call this after it: a second
    response delivered later must not push out the first one.
    """
    person_wave = ["emp_id", "survey_wave"]
    latest = Window.partitionBy(*person_wave).orderBy(
        F.col("submitted_at").desc_nulls_last(),
        F.col("survey_date").desc(),
        F.col(BATCH_DATE).desc(),
        F.col("survey_id").desc(),
    )
    kept = responses.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")

    latest_delivery = Window.partitionBy(*person_wave).orderBy(
        F.col("survey_date").desc(), F.col("survey_id").desc(), F.col(BATCH_DATE).desc()
    )
    kept_answers = (
        answers.join(
            kept.select(*person_wave, F.col("survey_id").alias("_kept_id")), person_wave, "left"
        )
        .filter(F.col("_kept_id").isNull() | (F.col("survey_id") == F.col("_kept_id")))
        .withColumn("_survey", F.dense_rank().over(latest_delivery))  # all rows of one delivery
        .filter("_survey = 1")
        .select(*answers.columns)
    )
    return kept, kept_answers


def wave_windows(responses: DataFrame) -> DataFrame:
    """(survey_wave, wave_start, wave_end) from each employee's first response in the wave.

    A second response weeks later must not stretch the wave: `wave_end` sets the churn cut-off
    for everybody.
    """
    first = responses.groupBy("emp_id", "survey_wave").agg(F.min("survey_date").alias("_first"))
    return first.groupBy("survey_wave").agg(
        F.min("_first").alias("wave_start"),
        F.max("_first").alias("wave_end"),
    )


def departures(scd2: DataFrame) -> DataFrame:
    """(emp_id, departure_date, departure_type): earliest termination known in SCD2.

    If several versions carry that same earliest date (e.g. `churn_type` corrected later), the
    latest version wins, deterministically.
    """
    order = Window.partitionBy("emp_id").orderBy(
        F.col("termination_date").asc(), F.col("valid_from").desc()
    )
    return (
        scd2.filter(F.col("termination_date").isNotNull())
        .withColumn("_rn", F.row_number().over(order))
        .filter("_rn = 1")
        .select(
            "emp_id",
            F.col("termination_date").alias("departure_date"),
            F.col("churn_type").alias("departure_type"),
        )
    )


def data_through(timesheets: DataFrame) -> str | None:
    """Last day with data (ISO date): the latest `_batch_date` in `silver_timesheets`.

    Labels and "window complete" flags use this, not the run's `batch_date`, so re-running an
    old date never turns observed labels back to NULL, and a run whose Silver is behind never
    claims to have observed days it hasn't. (`timesheets` is a mandatory daily table.)
    """
    latest = timesheets.agg(F.max(BATCH_DATE)).first()[0]
    return latest.isoformat() if latest else None


def employees_as_of(
    scd2: DataFrame, rows: DataFrame, date_col: str, per_employee: bool = True
) -> DataFrame:
    """Attach the employee version valid on `rows[date_col]` (closed-interval point-in-time).

    - `per_employee=True`: `rows` has `emp_id`; each row gets *its* employee's version (inner
      join, at most one match because versions never overlap).
    - `per_employee=False`: `rows` has no `emp_id`; each row is paired with every employee who
      has a version on that date (e.g. headcount on a wave's first day).
    """
    versions = scd2.select(
        F.col("emp_id").alias("_v_emp_id"),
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
        "valid_from",
        "valid_to",
    )
    on = F.col(date_col).between(F.col("valid_from"), F.col("valid_to"))
    if per_employee:
        on = on & (F.col("emp_id") == F.col("_v_emp_id"))
    joined = rows.join(versions, on).drop("valid_from", "valid_to")
    if per_employee:
        return joined.drop("_v_emp_id")
    return joined.withColumnRenamed("_v_emp_id", "emp_id")


def with_compa_ratio(active: DataFrame, partition_cols: list[str]) -> DataFrame:
    """Add `peer_median_rate_eur` and `compa_ratio` (rate / peer median per partition)."""
    keys = [*partition_cols, "department", "seniority_level"]
    medians = active.groupBy(*keys).agg(F.median("hourly_rate_eur").alias("peer_median_rate_eur"))
    return active.join(medians, keys).withColumn(
        "compa_ratio",
        F.when(
            F.col("peer_median_rate_eur") > 0,
            F.round(F.col("hourly_rate_eur") / F.col("peer_median_rate_eur"), 4),
        ),
    )


def compa_bucket(ratio: Column) -> Column:
    expr = None
    for label, low, high in COMPA_BUCKETS:
        cond = F.lit(True)
        if low is not None:
            cond = cond & (ratio >= low)
        if high is not None:
            cond = cond & (ratio < high)
        expr = F.when(cond, label) if expr is None else expr.when(cond, label)
    return expr


def enps_from_counts(promoters: Column, detractors: Column, respondents: Column) -> Column:
    """eNPS = (% promoters - % detractors) * 100, NULL without respondents (SANITY_CHECKS §2.1)."""
    return F.when(respondents > 0, F.round((promoters - detractors) / respondents * 100, 2))
