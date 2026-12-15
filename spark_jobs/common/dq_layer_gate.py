"""Silver and Gold DQ gates: did every expected table pass its ERROR checks in this run?

The jobs run their own checks, write them to `dq/dq_audit_results` and fail before publishing when
an ERROR check fails. This gate does not repeat them. It reads the audit rows of the layer and
batch date and fails when
- an expected table has no audit rows (its job did not run, or ran without checks);
- its rows come from another run (`run_id`), so an old result cannot pass for a new one;
- a required check is missing (`REQUIRED_CHECKS`: SCD2 intervals, no NULL EUR amounts);
- `silver_clients` or `silver_projects` is empty (`NON_EMPTY`): every fact row would then be
  quarantined as unknown, which is only a WARN;
- any ERROR check failed, except in a churn run for a later wave (`--cutoff-wave 2`): that job is
  started by hand, so re-running the DAG could not clear its failure.
WARN results are printed and do not stop the pipeline.

Survey tables and the HR Gold marts are only expected from the first survey date in Bronze on
(2026-01-09): before it, their jobs do nothing and write no audit rows. Churn features also need a
response of wave 1, the wave they are cut after.

Bronze has its own gate, `spark_jobs/bronze/dq_bronze_gate.py`, because the ingest jobs have no
checks of their own. A new Gold mart has to be added to `EXPECTED_TABLES` when its task is wired.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable

from delta.tables import DeltaTable
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

from dq.framework import DQGateFailedError
from spark_jobs.common.io import validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

EXPECTED_TABLES: dict[str, tuple[str, ...]] = {
    "silver": (
        "silver_clients",
        "silver_projects",
        "silver_employees_scd2",
        "silver_fx_rates_daily",
        "silver_timesheets",
        "silver_expenses",
        "silver_invoices",
        "silver_crm_events",
    ),
    "gold": (
        "gold_department_finance",
        "gold_project_profitability",
        "gold_project_profitability_summary",
        "gold_client_engagement",
    ),
}
# Only once Bronze holds `employee_surveys`.
SURVEY_TABLES: dict[str, tuple[str, ...]] = {
    "silver": ("silver_survey_responses", "silver_survey_answers"),
    "gold": (
        "gold_hr_enps_analytics",
        "gold_employee_churn_features",
        "gold_hr_attrition",
        "gold_survey_comments",
    ),
}
CHURN_TABLE, CHURN_WAVE = "gold_employee_churn_features", 1
MANUAL_PREFIX = f"{CHURN_TABLE}_wave_"  # audit name of later waves, not built by the DAG
# Full-load dimension -> the check whose `total_count` is its number of rows.
NON_EMPTY = {"silver_clients": "not_null_client_id", "silver_projects": "not_null_project_id"}
REQUIRED_CHECKS: dict[str, tuple[str, ...]] = {
    **{table: (check,) for table, check in NON_EMPTY.items()},
    "silver_employees_scd2": ("unique_emp_id_valid_from", "scd2_no_overlaps"),
    "silver_expenses": ("zero_null_amount_eur",),
    "silver_invoices": ("zero_null_amount_eur",),
}


def find_problems(
    rows: Iterable[Row], expected: Iterable[str], run_id: str | None = None
) -> list[str]:
    """Reasons to stop, given the audit rows of one layer and batch date (empty = gate passes)."""
    rows = list(rows)
    problems = []
    for table in expected:
        own = [r for r in rows if r["table_name"] == table]
        current = [r for r in own if run_id is None or r["run_id"] == run_id]
        if not current:
            problems.append(
                f"{table}: only results of another run" if own else f"{table}: no DQ results"
            )
            continue
        names = {r["check_name"] for r in current}
        problems += [
            f"{table}: check {name} is missing"
            for name in REQUIRED_CHECKS.get(table, ())
            if name not in names
        ]
        problems += [
            f"{table}: table is empty"
            for r in current
            if r["check_name"] == NON_EMPTY.get(table) and r["total_count"] == 0
        ]
    # All tables of the layer, also ones that are not listed above.
    problems += [
        f"{r['table_name']}.{r['check_name']} failed ({r['failed_count']}/{r['total_count']})"
        for r in rows
        if r["severity"] == "ERROR"
        and r["status"] != "PASS"
        and not r["table_name"].startswith(MANUAL_PREFIX)
    ]
    return problems


def expected_tables(
    spark: SparkSession, lakehouse: str, layer: str, batch_date: str
) -> tuple[str, ...]:
    """Tables that must have results for `batch_date`; the survey ones depend on the data."""

    def has_rows(zone: str, table: str, condition: str) -> bool:
        path = join_path(lakehouse, zone, table)
        if not DeltaTable.isDeltaTable(spark, path):
            return False
        return not spark.read.format("delta").load(path).where(condition).isEmpty()

    tables = EXPECTED_TABLES[layer]
    # By date, not "does the table exist": Jan 1-8 stay free of surveys when re-run later.
    if has_rows("bronze", "employee_surveys", f"_batch_date <= DATE '{batch_date}'"):
        tables += SURVEY_TABLES[layer]
    if CHURN_TABLE in tables and not has_rows(
        "silver", "silver_survey_responses", f"survey_wave = {CHURN_WAVE}"
    ):
        tables = tuple(t for t in tables if t != CHURN_TABLE)
    return tables


def run(
    spark: SparkSession,
    layer: str,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Raise `DQGateFailedError` if the layer is not fit for the next one; else return counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")
    expected = expected_tables(spark, lakehouse, layer, batch_date)

    rows: list[Row] = []
    if DeltaTable.isDeltaTable(spark, audit_path):
        rows = (
            spark.read.format("delta")
            .load(audit_path)
            .filter(F.col("batch_date") == F.lit(batch_date).cast("date"))
            .filter(F.col("layer") == layer)
            .collect()
        )
    warnings = [r for r in rows if r["status"] == "WARN"]
    for r in warnings:
        print(
            f"[DQ WARN] {r['table_name']}::{r['check_name']} {r['failed_count']}/{r['total_count']}"
        )
    problems = find_problems(rows, expected, run_id)
    if problems:
        raise DQGateFailedError(f"{layer} gate failed for {batch_date}: " + "; ".join(problems))
    return {"tables": len(expected), "checks": len(rows), "warnings": len(warnings)}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Silver or Gold DQ gate.")
    parser.add_argument("--layer", required=True, choices=sorted(EXPECTED_TABLES))
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument(
        "--run-id", default=None, help="Only accept results of this run (default: any run)."
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session(f"dq-{args.layer}-gate")
    try:
        counts = run(spark, args.layer, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"{args.layer} DQ gate batch_date={args.batch_date}: passed, {counts}")
    finally:
        spark.stop()
