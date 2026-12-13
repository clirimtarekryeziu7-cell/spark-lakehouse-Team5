"""Gold mart `gold_department_finance`: expenses by department, category and month.

Grain: `(department, category, year_month)`, where `year_month` = `yyyy-MM` of `expense_date`.
Metrics:
- `total_expense_eur` (sum of `amount_eur` from silver_expenses) and `expense_count`.
- Department-level HR metrics for that month, the same on every category row of the department
  (do not sum them across categories): `headcount` (distinct active employees), `billable_hours`
  (timesheet hours, attributed to the department of the SCD2 version valid on `work_date`),
  `available_hours` (active employee-weekdays × 8) and `billable_utilization_pct` = billable /
  available × 100 (NULL when nothing is available). See `spark_jobs/gold/labor.py`. They are NULL
  for a month with expenses but no HR data.
Rebuilt from all of Silver and overwritten on every run. Capacity is counted up to the latest
`_batch_date` in `silver_timesheets` (`labor.data_through`), not the run's `batch_date`, so
re-running any date gives the same table.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_rate, row_count_record
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date, write_full_load
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.gold.labor import (
    costed_timesheets,
    data_through,
    department_capacity,
    join_problems,
)
from spark_jobs.silver.finance_common import read_silver_table, unique_key_violations
from spark_jobs.silver.transform_employees_scd2 import TABLE_NAME as EMPLOYEES_SILVER
from spark_jobs.silver.transform_expenses import EXPENSES_SILVER
from spark_jobs.silver.transform_timesheets import TABLE_NAME as TIMESHEETS_SILVER

GOLD_TABLE = "gold_department_finance"
GRAIN = ["department", "category", "year_month"]
EXPECTED_SCHEMA = {
    "department": "string",
    "category": "string",
    "year_month": "string",
    "total_expense_eur": "double",
    "expense_count": "bigint",
    "headcount": "bigint",
    "billable_hours": "double",
    "available_hours": "double",
    "billable_utilization_pct": "double",
}


def department_hr_metrics(costed: DataFrame, capacity: DataFrame) -> DataFrame:
    """Headcount, billable and available hours per `(department, year_month)`."""
    billable = costed.groupBy("department", "year_month").agg(
        F.sum("hours").alias("billable_hours")
    )
    return (
        capacity.join(billable, ["department", "year_month"], "full")
        .fillna({"headcount": 0, "available_hours": 0.0, "billable_hours": 0.0})
        .withColumn(
            "billable_utilization_pct",
            F.when(
                F.col("available_hours") > 0,
                F.col("billable_hours") / F.col("available_hours") * 100,
            ),
        )
    )


def build_department_finance(expenses: DataFrame, hr_metrics: DataFrame) -> DataFrame:
    totals = (
        expenses.withColumn("year_month", F.date_format("expense_date", "yyyy-MM"))
        .groupBy(*GRAIN)
        .agg(
            F.sum("amount_eur").alias("total_expense_eur"),
            F.count("exp_id").alias("expense_count"),
        )
    )
    return totals.join(hr_metrics, ["department", "year_month"], "left").select(*EXPECTED_SCHEMA)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or str(uuid.uuid4())
    expenses = read_silver_table(spark, root, EXPENSES_SILVER)
    timesheets = read_silver_table(spark, root, TIMESHEETS_SILVER)
    employees = read_silver_table(spark, root, EMPLOYEES_SILVER)

    # Capacity runs up to the last day of HR data, whatever date is being re-run (the open SCD2
    # end is 9999-12-31). Before any timesheet exists, there is nothing to count against.
    last_day = data_through(timesheets) or date.fromisoformat(batch_date)
    costed = costed_timesheets(timesheets, employees).cache()
    hr_metrics = department_hr_metrics(costed, department_capacity(employees, last_day)).cache()
    out = build_department_finance(expenses, hr_metrics).cache()
    rows = out.count()
    info = {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": GOLD_TABLE}
    reconciled = expenses.count() - (out.agg(F.sum("expense_count")).first()[0] or 0)
    actual = {f.name: f.dataType.simpleString() for f in out.schema.fields}
    wrong_columns = sum(1 for c, t in EXPECTED_SCHEMA.items() if actual.get(c) != t)
    results = [
        row_count_record(out, **info),
        _result("expected_schema", wrong_columns, len(EXPECTED_SCHEMA), **info),
        *[check_not_null(out, column, **info) for column in [*GRAIN, "total_expense_eur"]],
        _result("unique_grain", unique_key_violations(out, *GRAIN), rows, **info),
        _result("expense_reconciliation", abs(reconciled), expenses.count(), **info),
        *_hr_checks(costed, hr_metrics, timesheets, out, last_day, info),
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)  # before the write: a failed gate leaves the mart as it was
    write_full_load(out, join_path(root, "gold", GOLD_TABLE))
    for df in (costed, hr_metrics, out):
        df.unpersist()

    print(f"{GOLD_TABLE} {batch_date}: {rows} rows")
    return {"rows": rows}


def missing_headcount(hr_metrics: DataFrame, last_day) -> int:
    """Department-months up to `last_day` with billable hours but headcount 0.

    Everyone with a valid timesheet is active in that department on that day, so this can only
    happen if capacity was cut too early. Later months (a mistyped future `work_date`) are left
    to Silver.
    """
    last_month = F.date_format(F.lit(last_day).cast("date"), "yyyy-MM")
    return hr_metrics.where(
        (F.col("year_month") <= last_month)
        & (F.col("billable_hours") > 0)
        & (F.col("headcount") == 0)
    ).count()


def _hr_checks(
    costed: DataFrame,
    hr_metrics: DataFrame,
    timesheets: DataFrame,
    out: DataFrame,
    last_day,
    info: dict,
):
    """Every timesheet has exactly one SCD2 version, its hours all reach a department, and no
    department-month with billable hours lacks capacity (all ERROR).

    WARN: department-months with HR data but no expense row (the mart's grain comes from
    expenses, so their headcount/hours are not in it), and utilization over 100%.
    """
    unmatched, multiple, ts_total = join_problems(costed)
    silver_hours = timesheets.agg(F.sum("hours")).first()[0] or 0.0
    gold_hours = hr_metrics.agg(F.sum("billable_hours")).first()[0] or 0.0
    hours_off = 1 if abs(silver_hours - gold_hours) > 0.01 else 0
    return [
        check_rate(unmatched, ts_total, check_name="pit_join_no_version", severity="ERROR", **info),
        check_rate(
            multiple, ts_total, check_name="pit_join_overlapping_versions", severity="ERROR", **info
        ),
        _result("hours_reconciliation", hours_off, 1, **info),
        check_rate(
            missing_headcount(hr_metrics, last_day),
            hr_metrics.count(),
            check_name="headcount_missing",
            severity="ERROR",
            **info,
        ),
        check_rate(
            hr_metrics.join(out, ["department", "year_month"], "left_anti").count(),
            hr_metrics.count(),
            check_name="hr_months_without_expenses",
            **info,
        ),
        check_rate(
            out.where(F.col("billable_utilization_pct") > 100).count(),
            out.count(),
            check_name="utilization_above_100",
            **info,
        ),
    ]


def _result(check_name: str, failed: int, total: int, **info: str) -> DQCheckResult:
    """ERROR check on the Gold mart (`failed` > 0 fails the gate)."""
    return DQCheckResult(
        run_id=info["run_id"],
        batch_date=date.fromisoformat(info["batch_date"]),
        layer=info["layer"],
        table_name=info["table_name"],
        check_name=check_name,
        severity="ERROR",
        status="FAIL" if failed else "PASS",
        failed_count=int(failed),
        total_count=int(total),
        checked_at=datetime.now(timezone.utc),
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
