"""Shared HR logic for the Finance Gold marts (owner: Cli).

- `costed_timesheets`: point-in-time join of `silver_timesheets` to `silver_employees_scd2`.
  SCD2 uses **closed** intervals with `9999-12-31` as the open end (see `docs/architecture.md` §3),
  so the predicate is `ts.emp_id = emp.emp_id AND ts.work_date BETWEEN emp.valid_from AND
  emp.valid_to`. Each timesheet gets the `hourly_rate_eur` and `department` of the version valid on
  its `work_date`, so a rate or department change only affects work done after it.
- `department_capacity`: headcount and available hours per `(department, year_month)`, from the
  SCD2 versions where the employee is active.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Hours one full-time employee can bill on one working day (Mon–Fri).
STANDARD_DAY_HOURS = 8.0


def costed_timesheets(timesheets: DataFrame, employees: DataFrame) -> DataFrame:
    """Every timesheet row with the SCD2 version valid on `work_date`.

    Left join, so no timesheet is lost: `_version_matches` = number of versions that cover the
    row (1 is correct; 0 = no rate found; > 1 = overlapping versions). Rows with 0 matches have
    NULL `hourly_rate_eur` / `department`; rows with > 1 appear once per matching version. The
    Gold jobs check both counts and fail before writing if either is non-zero.
    """
    versions = employees.select(
        F.col("emp_id").alias("_v_emp_id"),
        F.col("valid_from").alias("_v_from"),
        F.col("valid_to").alias("_v_to"),
        "hourly_rate_eur",
        "department",
    )
    joined = timesheets.select("ts_id", "emp_id", "project_id", "work_date", "hours").join(
        versions,
        (F.col("emp_id") == F.col("_v_emp_id"))
        & F.col("work_date").between(F.col("_v_from"), F.col("_v_to")),
        "left",
    )
    per_row = F.count("_v_emp_id").over(Window.partitionBy("ts_id", "emp_id", "work_date"))
    return (
        joined.withColumn("_version_matches", per_row)
        .withColumn("year_month", F.date_format("work_date", "yyyy-MM"))
        .drop("_v_emp_id", "_v_from", "_v_to")
    )


def join_problems(costed: DataFrame) -> tuple[int, int, int]:
    """(timesheets without a valid version, timesheets with overlapping versions, timesheets)."""
    per_ts = costed.groupBy("ts_id", "emp_id", "work_date").agg(
        F.max("_version_matches").alias("m")
    )
    row = per_ts.agg(
        F.sum(F.when(F.col("m") == 0, 1).otherwise(0)).alias("unmatched"),
        F.sum(F.when(F.col("m") > 1, 1).otherwise(0)).alias("multiple"),
        F.count(F.lit(1)).alias("total"),
    ).first()
    return int(row["unmatched"] or 0), int(row["multiple"] or 0), int(row["total"] or 0)


def department_capacity(employees: DataFrame, last_day) -> DataFrame:
    """Headcount and available hours per `(department, year_month)`, up to `last_day`.

    Each active SCD2 version is expanded to one row per day from `valid_from` to
    `LEAST(valid_to, last_day)` (the open end `9999-12-31` is cut at the last day of data).
    - `headcount`: distinct active employees in the department on any day of the month (someone
      who moved department that month counts in both).
    - `available_hours`: active employee-weekdays × `STANDARD_DAY_HOURS`.
    """
    end = F.least(F.col("valid_to"), F.lit(last_day).cast("date"))
    days = (
        employees.where(F.col("is_active"))
        .where(F.col("valid_from") <= end)
        .select("emp_id", "department", F.explode(F.sequence("valid_from", end)).alias("day"))
    )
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
