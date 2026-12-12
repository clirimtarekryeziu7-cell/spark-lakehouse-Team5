"""Silver Finance entry point: builds `silver_expenses`, then `silver_invoices`, for one batch date.

The logic lives in two modules:
- `transform_expenses.py`: deterministic dedup by `exp_id`, EUR conversion, quarantine.
- `transform_invoices.py`: ISO and `DD.MM.YYYY` dates, credit notes, `left_anti` check against
  `silver_projects`, EUR conversion, quarantine.
Both run the hard DQ check "zero NULL EUR amounts" and the gate before writing Silver.

Expenses run first because they do not need `silver_projects`.
Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.4, 3.5, 4.2.B.4-5) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.silver import transform_expenses, transform_invoices


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Build `silver/silver_expenses` and `silver/silver_invoices` for `batch_date`."""
    run_id = run_id or str(uuid.uuid4())
    transform_expenses.run(spark, batch_date, lakehouse_root, run_id)
    transform_invoices.run(spark, batch_date, lakehouse_root, run_id)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_invoices and silver_expenses.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-invoices-expenses")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
