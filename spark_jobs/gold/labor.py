"""Shared HR logic for the Finance Gold marts (owner: Cli).

- `costed_timesheets`: point-in-time join of `silver_timesheets` to `silver_employees_scd2`.
  SCD2 uses **closed** intervals with `9999-12-31` as the open end (see `docs/architecture.md` §3),
  so the predicate is `ts.emp_id = emp.emp_id AND ts.work_date BETWEEN emp.valid_from AND
  emp.valid_to`. Each timesheet gets the `hourly_rate_eur` and `department` of the version valid on
  its `work_date`, so a rate or department change only affects work done after it.
- `department_capacity`: headcount and available hours per `(department, year_month)`, from the
  SCD2 versions where the employee is active, up to `data_through(timesheets)`.
- `input_not_empty`: ERROR checks that each Silver input of a Finance Gold job has rows.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from dq.framework import DQCheckResult

# Hours one full-time employee can bill on one working day (Mon–Fri).
STANDARD_DAY_HOURS = 8.0
# One Silver timesheet row.
ROW_KEY = ("ts_id", "emp_id", "work_date", "_batch_date")


def costed_timesheets(timesheets: DataFrame, employees: DataFrame) -> DataFrame:
    """Every timesheet row with the SCD2 version valid on `work_date`.

    Left join, so no timesheet is lost: `_version_matches` = number of versions that cover the
    row (1 is correct; 0 = no rate found; > 1 = overlapping versions). Rows with 0 matches have
    NULL `hourly_rate_eur` / `department`; rows with > 1 appear once per matching version. The
    Gold jobs check both counts and fail before writing if either is non-zero.

    Matches are counted per Silver row (`ts_id`, `emp_id`, `work_date`, `_batch_date`), so the
    same `ts_id` arriving again in a later batch is not mistaken for overlapping versions (that
    case has its own `duplicate_ts_id` WARN).
    """
    if "_batch_date" not in timesheets.columns:
        timesheets = timesheets.withColumn("_batch_date", F.lit(None).cast("date"))
    versions = employees.select(
        F.col("emp_id").alias("_v_emp_id"),
        F.col("valid_from").alias("_v_from"),
        F.col("valid_to").alias("_v_to"),
        "hourly_rate_eur",
        "department",
    )
    joined = timesheets.select(*ROW_KEY, "project_id", "hours").join(
        versions,
        (F.col("emp_id") == F.col("_v_emp_id"))
        & F.col("work_date").between(F.col("_v_from"), F.col("_v_to")),
        "left",
    )
    per_row = F.count("_v_emp_id").over(Window.partitionBy(*ROW_KEY))
    return (
        joined.withColumn("_version_matches", per_row)
        .withColumn("year_month", F.date_format("work_date", "yyyy-MM"))
        .drop("_v_emp_id", "_v_from", "_v_to")
    )


def join_problems(costed: DataFrame) -> tuple[int, int, int]:
    """(timesheets without a valid version, timesheets with overlapping versions, timesheets)."""
    per_ts = costed.groupBy(*ROW_KEY).agg(F.max("_version_matches").alias("m"))
    row = per_ts.agg(
        F.sum(F.when(F.col("m") == 0, 1).otherwise(0)).alias("unmatched"),
        F.sum(F.when(F.col("m") > 1, 1).otherwise(0)).alias("multiple"),
        F.count(F.lit(1)).alias("total"),
    ).first()
    return int(row["unmatched"] or 0), int(row["multiple"] or 0), int(row["total"] or 0)


def data_through(timesheets: DataFrame):
    """Last day with HR data: the latest `_batch_date` in `silver_timesheets` (None if empty).

    Capacity is counted up to this day, not up to the run's `batch_date`: billable hours come from
    all of Silver, so cutting capacity at an older `batch_date` would inflate utilization (and give
    later months headcount 0) when an old date is re-run. Using `_batch_date` rather than
    `work_date` also keeps a mistyped future `work_date` from adding capacity for months that have
    not happened. Same rule as `hr_common.data_through()` for the HR Gold marts.
    """
    return timesheets.agg(F.max("_batch_date")).first()[0]


def active_days(employees: DataFrame, last_day) -> DataFrame:
    """One row per `(emp_id, department, day)` on which the employee is active, up to `last_day`.

    Each active SCD2 version is expanded from `valid_from` to
    `LEAST(valid_to, last_day, termination_date − 1)`: the open end `9999-12-31` is cut at
    `last_day`, and nobody is available from their termination date on (the same rule as Silver's
    `post_termination_entry`), even if the inactive snapshot arrived later. Empty when `last_day`
    is None (no HR data yet).
    """
    if "termination_date" not in employees.columns:
        employees = employees.withColumn("termination_date", F.lit(None).cast("date"))
    terminations = employees.groupBy("emp_id").agg(F.min("termination_date").alias("_term"))
    # Spark's LEAST skips NULLs, so a missing last_day must empty the result explicitly.
    cut = F.lit(last_day).cast("date")
    end = F.least(
        F.col("valid_to"),
        cut,
        F.coalesce(F.date_sub("_term", 1), F.col("valid_to")),
    )
    return (
        employees.join(terminations, "emp_id", "left")
        .where(F.col("is_active") & cut.isNotNull())
        .where(F.col("valid_from") <= end)
        .select("emp_id", "department", F.explode(F.sequence("valid_from", end)).alias("day"))
    )


def department_capacity(days: DataFrame) -> DataFrame:
    """Headcount and available hours per `(department, year_month)` from `active_days(...)`.

    - `headcount`: distinct active employees in the department on any day of the month. Someone
      who moved department that month counts in both, so department headcounts can add up to
      slightly more than the company total (1,203 vs 1,200 employees on the 1–14 Jan 2026
      slice). The HR view uses headcount on one day (the first survey day) instead.
    - `available_hours`: active employee-weekdays × `STANDARD_DAY_HOURS`. Weekend timesheet hours
      still count as billable, so utilization can go above 100% (`utilization_above_100` WARN).
    """
    weekday = ~F.dayofweek("day").isin(1, 7)  # Spark: 1 = Sunday, 7 = Saturday
    return (
        days.withColumn("year_month", F.date_format("day", "yyyy-MM"))
        .groupBy("department", "year_month")
        .agg(
            F.countDistinct("emp_id").alias("headcount"),
            (F.sum(F.when(weekday, 1).otherwise(0)) * F.lit(STANDARD_DAY_HOURS)).alias(
                "available_hours"
            ),
        )
    )


def hours_without_capacity(costed: DataFrame, days: DataFrame, last_day) -> int:
    """Timesheets up to `last_day` whose employee is not counted as available that day.

    A timesheet's hours are billable in the department of the SCD2 version valid on `work_date`,
    so the same `(emp_id, department, day)` must be in `active_days`. Otherwise utilization has
    hours without the matching capacity: capacity cut too early (in a later month or inside a
    month) or a timesheet on an inactive version. Timesheets without any version
    (`pit_join_no_version`) and later than `last_day` (a mistyped future `work_date`, left to
    Silver) are not counted here, so each failure has one cause.
    """
    if last_day is None:
        return 0
    worked = costed.where(
        F.col("department").isNotNull() & (F.col("work_date") <= F.lit(last_day).cast("date"))
    )
    available = days.select("emp_id", "department", F.col("day").alias("work_date"))
    return worked.join(available, ["emp_id", "department", "work_date"], "left_anti").count()


def input_not_empty(inputs: dict[str, DataFrame], **info: str) -> list[DQCheckResult]:
    """One ERROR check per Silver input: `input_not_empty_<name>` fails when it has no rows.

    Every other check passes on empty data (nothing to count), so without these a Gold job reading
    an empty or wiped Silver table would overwrite its mart with 0 rows.
    """
    results = []
    for name, df in inputs.items():
        rows = df.count()
        results.append(
            DQCheckResult(
                run_id=info["run_id"],
                batch_date=date.fromisoformat(str(info["batch_date"])),
                layer=info["layer"],
                table_name=info["table_name"],
                check_name=f"input_not_empty_{name}",
                severity="ERROR",
                status="PASS" if rows else "FAIL",
                failed_count=0 if rows else 1,
                total_count=rows,
                checked_at=datetime.now(timezone.utc),
            )
        )
    return results
