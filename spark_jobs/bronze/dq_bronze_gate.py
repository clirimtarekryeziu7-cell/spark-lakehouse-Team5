"""Bronze DQ gate: non-empty partitions, malformed-row counts and per-table row counts.

For each `batch_date`:
- Mandatory daily tables (`employees`, `timesheets`, `invoices`, `expenses`, `crm_events`)
  must have a non-empty partition (ERROR). `fx_rates` is mandatory on weekdays only.
- `employee_surveys` only drops on survey-wave dates, so it gets a row count but no emptiness check.
- Full-load tables (`clients`, `projects`, `survey_questions`) must be non-empty (ERROR).
- Tables read with a `_corrupt_record` column get a `corrupt_records` WARN check: malformed
  source rows are kept in Bronze, and this makes them visible (Silver quarantines them).
- Every table also gets an informational `row_count` record (feeds the pipeline-health dashboard).

Results are written idempotently to `dq/dq_audit_results` (layer=`bronze`) and any hard failure
raises `DQGateFailedError`.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from dq.checks import check_corrupt_records, check_non_empty_partition, row_count_record
from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import CORRUPT_RECORD_COL, partition_predicate
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

# table -> allow empty on weekends
MANDATORY_DAILY_TABLES: dict[str, bool] = {
    "employees": False,
    "timesheets": False,
    "invoices": False,
    "expenses": False,
    "crm_events": False,
    "fx_rates": True,
}
OPTIONAL_DAILY_TABLES = ("employee_surveys",)
FULL_LOAD_TABLES = ("clients", "projects", "survey_questions")


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    enforce: bool = True,
) -> list[DQCheckResult]:
    """Evaluate Bronze checks for `batch_date`, persist them, and enforce the hard gate."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="bronze")

    def load(table: str):
        path = join_path(lakehouse, "bronze", table)
        if not DeltaTable.isDeltaTable(spark, path):
            return None
        return spark.read.format("delta").load(path)

    def empty_like():
        return spark.range(0)

    results: list[DQCheckResult] = []

    def add_checks(df, table: str, *, non_empty: bool, weekend_ok: bool = False) -> None:
        if non_empty:
            results.append(
                check_non_empty_partition(
                    df, table_name=table, allow_weekends_empty=weekend_ok, **common
                )
            )
        if CORRUPT_RECORD_COL in df.columns:
            results.append(check_corrupt_records(df, table_name=table, **common))
        results.append(row_count_record(df, table_name=table, **common))

    def partition(table: str):
        df = load(table)
        return df.where(partition_predicate(batch_date)) if df is not None else empty_like()

    for table, weekend_ok in MANDATORY_DAILY_TABLES.items():
        add_checks(partition(table), table, non_empty=True, weekend_ok=weekend_ok)

    for table in OPTIONAL_DAILY_TABLES:
        add_checks(partition(table), table, non_empty=False)

    for table in FULL_LOAD_TABLES:
        df = load(table)
        add_checks(df if df is not None else empty_like(), table, non_empty=True)

    write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
    if enforce:
        enforce_dq_gate(results)
    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Bronze DQ gate for a batch date.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("dq-bronze-gate")
    try:
        res = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        failed = [r for r in res if r.status != "PASS"]
        print(
            f"Bronze DQ gate batch_date={args.batch_date}: "
            f"{len(res)} checks, {len(failed)} not PASS"
        )
    finally:
        spark.stop()
