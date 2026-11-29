"""Bronze ingestion for the Finance domain: `fx_rates`, `invoices`, `expenses`.

- `fx_rates/date=<batch_date>/part-000.json` — multi-line JSON array of 6 currency pairs.
  Delivered on **weekdays only**: a missing weekend file is skipped (not an error).
- `invoices/date=<batch_date>/part-000.jsonl` — `issued_at` / `paid_at` kept as raw strings
  (mixed ISO and `DD.MM.YYYY`); negative `amount` (credit notes) kept as-is.
- `expenses/date=<batch_date>/part-000.csv`.

All text sources use explicit all-string schemas (zero lossy casts; typing happens in Silver).
Malformed records (JSON and CSV) are preserved in `_corrupt_record`. Each table is partitioned by
`_batch_date` and a run replaces only that partition (idempotent).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession

from spark_jobs.common.io import CORRUPT_RECORD_COL, ingest_daily_file, string_schema
from spark_jobs.common.spark_session import get_lakehouse_root, get_landing_root, get_spark_session

FX_RATES_RAW_SCHEMA = string_schema(
    "rate_date", "currency_from", "currency_to", "rate", corrupt_record=True
)
INVOICES_RAW_SCHEMA = string_schema(
    "inv_id",
    "client_id",
    "project_id",
    "amount",
    "currency",
    "issued_at",
    "paid_at",
    corrupt_record=True,
)
EXPENSES_RAW_SCHEMA = string_schema(
    "exp_id", "department", "category", "amount", "currency", "expense_date", corrupt_record=True
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest `fx_rates`, `invoices`, `expenses` for `batch_date`; return row counts per table."""
    landing = get_landing_root(landing_root)
    lakehouse = get_lakehouse_root(lakehouse_root)

    def read_json(schema, multi_line: bool):
        def _read(path: str) -> DataFrame:
            return (
                spark.read.option("multiLine", str(multi_line).lower())
                .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COL)
                .schema(schema)
                .json(path)
            )

        return _read

    def read_expenses(path: str) -> DataFrame:
        return (
            spark.read.option("header", "true")
            .option("enforceSchema", "false")
            .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COL)
            .schema(EXPENSES_RAW_SCHEMA)
            .csv(path)
        )

    common = dict(batch_date=batch_date, landing_root=landing, lakehouse_root=lakehouse)
    return {
        "fx_rates": ingest_daily_file(
            spark,
            dataset="fx_rates",
            filename="part-000.json",
            read_fn=read_json(FX_RATES_RAW_SCHEMA, multi_line=True),
            required=False,  # no Sat/Sun files
            weekdays_only=True,  # warn if a weekday file is missing
            **common,
        ),
        "invoices": ingest_daily_file(
            spark,
            dataset="invoices",
            filename="part-000.jsonl",
            read_fn=read_json(INVOICES_RAW_SCHEMA, multi_line=False),
            **common,
        ),
        "expenses": ingest_daily_file(
            spark, dataset="expenses", filename="part-000.csv", read_fn=read_expenses, **common
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest Finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    try:
        counts = run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
        print(f"Bronze finance ingest batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
