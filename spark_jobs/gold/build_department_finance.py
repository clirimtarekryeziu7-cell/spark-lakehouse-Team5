"""Gold mart `gold_department_finance`: expenses by department, category and month.

Grain: `(department, category, year_month)`, where `year_month` = `yyyy-MM` of `expense_date`.
Metrics: `total_expense_eur` (sum of `amount_eur` from silver_expenses) and `expense_count`.
Rebuilt from all of silver_expenses and overwritten on every run, so re-running any date gives the
same table.

Not yet included: departmental headcount and billable utilization (assignment §4.2.C.2). They need
`silver_employees_scd2` and `silver_timesheets` (HR, PR #3), which are not on `main` yet.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import row_count_record
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date, write_full_load
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.finance_common import read_silver_table, unique_key_violations
from spark_jobs.silver.transform_expenses import EXPENSES_SILVER

GOLD_TABLE = "gold_department_finance"
GRAIN = ["department", "category", "year_month"]
EXPECTED_SCHEMA = {
    "department": "string",
    "category": "string",
    "year_month": "string",
    "total_expense_eur": "double",
    "expense_count": "bigint",
}


def build_department_finance(expenses: DataFrame) -> DataFrame:
    return (
        expenses.withColumn("year_month", F.date_format("expense_date", "yyyy-MM"))
        .groupBy(*GRAIN)
        .agg(
            F.sum("amount_eur").alias("total_expense_eur"),
            F.count("exp_id").alias("expense_count"),
        )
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
    expenses = read_silver_table(spark, root, EXPENSES_SILVER)

    out = build_department_finance(expenses).cache()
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
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)  # before the write: a failed gate leaves the mart as it was
    write_full_load(out, join_path(root, "gold", GOLD_TABLE))
    out.unpersist()

    print(f"{GOLD_TABLE} {batch_date}: {rows} rows")
    return {"rows": rows}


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
