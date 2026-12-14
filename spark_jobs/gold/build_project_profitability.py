"""Gold marts `gold_project_profitability` and `gold_project_profitability_summary` (owner: Cli).

Monthly mart, grain `(project_id, year_month)`:
- Revenue from `silver_invoices` (orphans were already quarantined), month of `issued_date`:
  `invoiced_revenue_eur` (sum of positive `amount_eur`), `credit_notes_eur` (sum of negative
  `amount_eur`, so <= 0), `net_revenue_eur` = invoiced + credit notes.
- Labour from `silver_timesheets`, month of `work_date`: `billable_hours` = sum of `hours` (every
  Silver timesheet has a project, so all of them are billable), `labor_cost_eur` = sum of
  `hours × hourly_rate_eur`, with the rate of the `silver_employees_scd2` version valid on
  `work_date` (`work_date BETWEEN valid_from AND valid_to`, see `spark_jobs/gold/labor.py`).
- `gross_margin_eur` = net revenue − labour cost; `gross_margin_pct` = margin / net revenue × 100,
  only when net revenue is positive (at least 1 cent): with zero or negative net revenue (a month of
  only credit notes) the ratio has no meaning (a loss would show as a profit), so it is NULL and
  the EUR margin tells the story; `budget_utilization_pct` = labour cost / `budget_eur` × 100 (NULL
  when the budget is missing or <= 0), plus running totals per project for budget burn.
- A project-month with only revenue or only labour still gets a row (the other side is 0).

Summary mart, grain `project_id`: the same metrics over all months.

An empty Silver input fails `input_not_empty_<input>` (ERROR), so a wiped input can never overwrite
the marts with 0 rows. Both marts are rebuilt from all of Silver and overwritten after the DQ gate
passes, so re-running any date gives the same tables (two writes: if the summary write fails,
re-run the date). Checks (ERROR unless noted): expected schema, unique grain, non-NULL metrics,
revenue and hours of both marts reconcile with Silver per project, every timesheet matches exactly
one SCD2 version, credit notes <= 0 and invoiced revenue / hours / labour cost >= 0; WARN:
`budget_overrun` (projects past 100% of budget) and `duplicate_ts_id` (a `ts_id` in more than one
Silver batch is counted once per copy, as in Silver).
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

from dq.checks import check_expected_schema, check_rate, check_unique_key, row_count_record
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date, write_full_load
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.gold.labor import costed_timesheets, input_not_empty, join_problems
from spark_jobs.silver.finance_common import read_silver_table
from spark_jobs.silver.transform_employees_scd2 import TABLE_NAME as EMPLOYEES_SILVER
from spark_jobs.silver.transform_invoices import INVOICES_SILVER, PROJECTS_SILVER
from spark_jobs.silver.transform_timesheets import TABLE_NAME as TIMESHEETS_SILVER

GOLD_TABLE = "gold_project_profitability"
SUMMARY_TABLE = "gold_project_profitability_summary"
GRAIN = ["project_id", "year_month"]
# Two amounts are "equal" when they agree to the cent.
EUR_TOLERANCE = 0.01

_PROJECT = [
    StructField("project_id", StringType()),
    StructField("client_id", StringType()),
    StructField("project_status", StringType()),
    StructField("budget_eur", DoubleType()),
]
_METRICS = [
    StructField("invoiced_revenue_eur", DoubleType()),
    StructField("credit_notes_eur", DoubleType()),
    StructField("net_revenue_eur", DoubleType()),
    StructField("invoice_count", LongType()),
    StructField("credit_note_count", LongType()),
    StructField("billable_hours", DoubleType()),
    StructField("labor_cost_eur", DoubleType()),
    StructField("gross_margin_eur", DoubleType()),
    StructField("gross_margin_pct", DoubleType()),
    StructField("budget_utilization_pct", DoubleType()),
]
EXPECTED_SCHEMA = StructType(
    [
        *_PROJECT[:1],
        StructField("year_month", StringType()),
        *_PROJECT[1:],
        *_METRICS,
        StructField("employee_count", LongType()),
        StructField("cumulative_labor_cost_eur", DoubleType()),
        StructField("cumulative_budget_utilization_pct", DoubleType()),
    ]
)
SUMMARY_SCHEMA = StructType(
    [
        *_PROJECT,
        StructField("first_month", StringType()),
        StructField("last_month", StringType()),
        StructField("active_months", LongType()),
        *_METRICS,
    ]
)
SUMS = [
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "net_revenue_eur",
    "invoice_count",
    "credit_note_count",
    "billable_hours",
    "labor_cost_eur",
]


def _margin_pct():
    """gross margin / net revenue × 100, NULL unless net revenue is at least 1 cent (module doc)."""
    net = F.col("net_revenue_eur")
    return F.when(net >= EUR_TOLERANCE, F.col("gross_margin_eur") / net * 100)


def _budget_pct(cost, budget):
    return F.when(budget > 0, cost / budget * 100)


def revenue_by_project_month(invoices: DataFrame) -> DataFrame:
    credit = F.col("is_credit_note")
    return (
        invoices.withColumn("year_month", F.date_format("issued_date", "yyyy-MM"))
        .groupBy(*GRAIN)
        .agg(
            F.sum(F.when(~credit, F.col("amount_eur")).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(credit, F.col("amount_eur")).otherwise(0.0)).alias("credit_notes_eur"),
            F.count(F.when(~credit, 1)).alias("invoice_count"),
            F.count(F.when(credit, 1)).alias("credit_note_count"),
        )
    )


def labor_by_project_month(costed: DataFrame) -> DataFrame:
    return costed.groupBy(*GRAIN).agg(
        F.sum("hours").alias("billable_hours"),
        F.sum(F.col("hours") * F.col("hourly_rate_eur")).alias("labor_cost_eur"),
        F.countDistinct("emp_id").alias("employee_count"),
    )


def build_project_profitability(
    invoices: DataFrame, costed: DataFrame, projects: DataFrame
) -> DataFrame:
    """Monthly mart from Silver invoices, costed timesheets and projects."""
    zero = {
        "invoiced_revenue_eur": 0.0,
        "credit_notes_eur": 0.0,
        "billable_hours": 0.0,
        "labor_cost_eur": 0.0,
        "invoice_count": 0,
        "credit_note_count": 0,
        "employee_count": 0,
    }
    project_info = projects.select(
        "project_id",
        "client_id",
        F.col("status").alias("project_status"),
        F.col("budget_eur").cast("double").alias("budget_eur"),
    )
    by_project = (
        Window.partitionBy("project_id")
        .orderBy("year_month")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    monthly = (
        revenue_by_project_month(invoices)
        .join(labor_by_project_month(costed), GRAIN, "full")
        .fillna(zero)
        .join(project_info, "project_id", "left")
        .withColumn("net_revenue_eur", F.col("invoiced_revenue_eur") + F.col("credit_notes_eur"))
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn("gross_margin_pct", _margin_pct())
        .withColumn(
            "budget_utilization_pct", _budget_pct(F.col("labor_cost_eur"), F.col("budget_eur"))
        )
        .withColumn("cumulative_labor_cost_eur", F.sum("labor_cost_eur").over(by_project))
        .withColumn(
            "cumulative_budget_utilization_pct",
            _budget_pct(F.col("cumulative_labor_cost_eur"), F.col("budget_eur")),
        )
    )
    return monthly.select(*[f.name for f in EXPECTED_SCHEMA.fields])


def build_project_summary(monthly: DataFrame) -> DataFrame:
    """One row per project: the monthly metrics summed over all months."""
    keys = [f.name for f in _PROJECT]
    summary = (
        monthly.groupBy(*keys)
        .agg(
            F.min("year_month").alias("first_month"),
            F.max("year_month").alias("last_month"),
            F.count(F.lit(1)).alias("active_months"),
            *[F.sum(c).alias(c) for c in SUMS],
        )
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn("gross_margin_pct", _margin_pct())
        .withColumn(
            "budget_utilization_pct", _budget_pct(F.col("labor_cost_eur"), F.col("budget_eur"))
        )
    )
    return summary.select(*[f.name for f in SUMMARY_SCHEMA.fields])


def _mismatched_projects(expected: DataFrame, actual: DataFrame) -> tuple[int, int]:
    """(projects whose total `a` in `actual` differs from `e` in `expected`, projects)."""
    compared = expected.join(actual, "project_id", "full").select(
        F.abs(F.coalesce(F.col("e"), F.lit(0.0)) - F.coalesce(F.col("a"), F.lit(0.0))).alias("d")
    )
    row = compared.agg(
        F.sum(F.when(F.col("d") > EUR_TOLERANCE, 1).otherwise(0)), F.count(F.lit(1))
    ).first()
    return int(row[0] or 0), int(row[1] or 0)


def _per_project(df: DataFrame, value, alias: str) -> DataFrame:
    return df.groupBy("project_id").agg(F.sum(value).alias(alias))


def quality_checks(
    monthly: DataFrame,
    summary: DataFrame,
    invoices: DataFrame,
    costed: DataFrame,
    timesheets: DataFrame,
    **common: str,
) -> list:
    gold = {**common, "layer": "gold", "table_name": GOLD_TABLE}
    gold_summary = {**common, "layer": "gold", "table_name": SUMMARY_TABLE}

    unmatched, multiple, ts_total = join_problems(costed)
    revenue_bad, revenue_total = _mismatched_projects(
        _per_project(invoices, "amount_eur", "e"),
        _per_project(monthly, "net_revenue_eur", "a"),
    )
    hours_bad, hours_total = _mismatched_projects(
        _per_project(timesheets, "hours", "e"),
        _per_project(monthly, "billable_hours", "a"),
    )
    summary_bad = 0
    for silver, value, column in (
        (invoices, "amount_eur", "net_revenue_eur"),
        (timesheets, "hours", "billable_hours"),
    ):
        bad, _ = _mismatched_projects(
            _per_project(silver, value, "e"), _per_project(summary, column, "a")
        )
        summary_bad += bad
    duplicate_ts = timesheets.groupBy("ts_id").count().where(F.col("count") > 1).count()
    bad_signs = monthly.where(
        (F.col("credit_notes_eur") > 0)
        | (F.col("invoiced_revenue_eur") < 0)
        | (F.col("billable_hours") < 0)
        | (F.col("labor_cost_eur") < 0)
    ).count()
    monthly_rows = monthly.count()
    summary_rows = summary.count()
    overrun = summary.where(F.col("budget_utilization_pct") > 100).count()

    def error(name: str, failed: int, total: int, info: dict):
        return check_rate(failed, total, check_name=name, severity="ERROR", **info)

    return [
        row_count_record(monthly, **gold),
        check_expected_schema(monthly, EXPECTED_SCHEMA, **gold),
        check_unique_key(monthly, GRAIN, **gold),
        *[
            check_not_null(monthly, c, **gold)
            for c in ("net_revenue_eur", "billable_hours", "labor_cost_eur", "gross_margin_eur")
        ],
        error("revenue_reconciliation", revenue_bad, revenue_total, gold),
        error("hours_reconciliation", hours_bad, hours_total, gold),
        error("pit_join_no_version", unmatched, ts_total, gold),
        error("pit_join_overlapping_versions", multiple, ts_total, gold),
        error("metric_signs", bad_signs, monthly_rows, gold),
        check_rate(duplicate_ts, ts_total, check_name="duplicate_ts_id", **gold),
        row_count_record(summary, **gold_summary),
        check_expected_schema(summary, SUMMARY_SCHEMA, **gold_summary),
        check_unique_key(summary, ["project_id"], **gold_summary),
        error("summary_reconciliation", summary_bad, summary_rows * 2, gold_summary),
        check_rate(overrun, summary_rows, check_name="budget_overrun", **gold_summary),
    ]


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or str(uuid.uuid4())

    invoices = read_silver_table(spark, root, INVOICES_SILVER)
    timesheets = read_silver_table(spark, root, TIMESHEETS_SILVER)
    employees = read_silver_table(spark, root, EMPLOYEES_SILVER)
    projects = read_silver_table(spark, root, PROJECTS_SILVER)

    costed = costed_timesheets(timesheets, employees).cache()
    monthly = build_project_profitability(invoices, costed, projects).cache()
    summary = build_project_summary(monthly).cache()

    inputs = {
        "invoices": invoices,
        "timesheets": timesheets,
        "employees": employees,
        "projects": projects,
    }
    gold = {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": GOLD_TABLE}
    results = [
        *input_not_empty(inputs, **gold),
        *quality_checks(
            monthly, summary, invoices, costed, timesheets, run_id=run_id, batch_date=batch_date
        ),
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)  # before the writes: a failed gate leaves both marts as they were
    write_full_load(monthly, join_path(root, "gold", GOLD_TABLE))
    write_full_load(summary, join_path(root, "gold", SUMMARY_TABLE))

    counts = {"rows": monthly.count(), "projects": summary.count()}
    for df in (costed, monthly, summary):
        df.unpersist()
    print(f"{GOLD_TABLE} {batch_date}: {counts['rows']} rows, {counts['projects']} projects")
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
