"""Silver expenses: type, validate, deduplicate by `exp_id`, convert to EUR.

Reads bronze/expenses for one batch date and replaces that partition of silver/silver_expenses.

- Quarantine (`silver_quarantine/expenses`, with `dq_reasons`): `malformed_record`,
  `missing_exp_id`, `missing_department`, `invalid_category` (not one of the 7 in the assignment),
  `invalid_amount` (non-numeric, NaN or infinite), `invalid_currency`, `invalid_date`
  (`expense_date` not `YYYY-MM-DD`), and `duplicate_exp_id` for the extra copies.
- Dedup (docs/architecture.md §4): among the batch's valid rows sharing an `exp_id`, keep the
  latest `_ingested_at`, then the greatest `_source_file`, then the lowest `amount` (never overstate
  cost, as HR does for timesheets), then the greatest `_row_hash` (SHA-256 of the raw values). The
  source repeats an `exp_id` inside one file with different amounts, so these last two keys decide,
  and the same row wins on every re-run. Scope is one batch: ids embed the date, and the
  `cross_batch_duplicate_exp_id` WARN shows if an id ever reappears on another day.
- EUR: `amount_eur = amount * rate`, using `silver_fx_rates_daily` on `expense_date` (EUR = 1.0).
  A missing rate leaves `amount_eur` NULL, so the hard `zero_null_amount_eur` check stops the run.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_zero_null_eur, row_count_record
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import replace_partition, validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.crm_checks import build_result, quarantine_ratio_result
from spark_jobs.silver.finance_common import (
    MAX_DUPLICATE_RATE,
    VALID_CURRENCIES,
    VALID_EXPENSE_CATEGORIES,
    add_rate_to_eur,
    corrupt_text,
    ids_seen_in_other_batches,
    is_corrupt,
    is_finite,
    parse_iso_date,
    read_silver_table,
    row_hash,
    schema_result,
    unique_key_violations,
)
from spark_jobs.silver.transform_fx_rates import FX_RATES_SILVER

EXPENSES_SILVER = "silver_expenses"
QUARANTINE_NAME = "expenses"
RAW_COLUMNS = ["exp_id", "department", "category", "amount", "currency", "expense_date"]
EXPECTED_SCHEMA = {
    "exp_id": "string",
    "department": "string",
    "category": "string",
    "amount": "double",
    "currency": "string",
    "expense_date": "date",
    "rate_to_eur": "double",
    "amount_eur": "double",
    "_batch_date": "date",
}


def build_expenses(
    bronze: DataFrame, fx: DataFrame, batch_date: str
) -> tuple[DataFrame, DataFrame]:
    """Return (Silver rows, quarantine rows) for one batch date."""
    as_of = F.to_date(F.lit(validate_batch_date(batch_date)))
    batch = bronze.where(F.col("_batch_date") == as_of)

    amount = F.col("amount").cast("double")
    expense_date = parse_iso_date(F.col("expense_date"))
    reasons = F.array_compact(
        F.array(
            F.when(is_corrupt(batch), F.lit("malformed_record")),
            F.when(F.col("exp_id").isNull() | (F.trim("exp_id") == ""), F.lit("missing_exp_id")),
            F.when(
                F.col("department").isNull() | (F.trim("department") == ""),
                F.lit("missing_department"),
            ),
            F.when(
                F.col("category").isNull() | ~F.col("category").isin(*VALID_EXPENSE_CATEGORIES),
                F.lit("invalid_category"),
            ),
            F.when(~is_finite(amount), F.lit("invalid_amount")),
            F.when(
                F.col("currency").isNull() | ~F.col("currency").isin(*VALID_CURRENCIES),
                F.lit("invalid_currency"),
            ),
            F.when(expense_date.isNull(), F.lit("invalid_date")),
        )
    )
    checked = (
        batch.withColumn("dq_reasons", reasons)
        .withColumn("_valid", F.size("dq_reasons") == 0)
        .withColumn("_row_hash", row_hash(*RAW_COLUMNS))
    )
    by_exp_id = Window.partitionBy("exp_id", "_valid").orderBy(
        F.col("_ingested_at").desc(),
        F.col("_source_file").desc(),
        amount.asc(),
        F.col("_row_hash").desc(),
    )
    checked = checked.withColumn("_rn", F.row_number().over(by_exp_id)).withColumn(
        "dq_reasons",
        F.when(F.col("_valid") & (F.col("_rn") > 1), F.array(F.lit("duplicate_exp_id"))).otherwise(
            F.col("dq_reasons")
        ),
    )

    kept = checked.where(F.size("dq_reasons") == 0).select(
        "exp_id",
        "department",
        "category",
        amount.alias("amount"),
        "currency",
        expense_date.alias("expense_date"),
        "_batch_date",
    )
    clean = (
        add_rate_to_eur(kept, "expense_date", "currency", fx)
        .withColumn("amount_eur", F.col("amount") * F.col("rate_to_eur"))
        .select(*EXPECTED_SCHEMA)
    )
    quarantine = checked.where(F.size("dq_reasons") > 0).select(
        *RAW_COLUMNS,
        corrupt_text(checked),
        "_ingested_at",
        "_source_file",
        "dq_reasons",
        "_batch_date",
    )
    return clean, quarantine


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or str(uuid.uuid4())
    bronze = spark.read.format("delta").load(join_path(root, "bronze", "expenses"))
    fx = read_silver_table(spark, root, FX_RATES_SILVER)

    read_count = bronze.where(F.col("_batch_date") == F.to_date(F.lit(batch_date))).count()
    clean, quarantine = build_expenses(bronze, fx, batch_date)
    clean, quarantine = clean.cache(), quarantine.cache()
    valid_count, quarantined_count = clean.count(), quarantine.count()
    duplicates = quarantine.where(F.array_contains("dq_reasons", "duplicate_exp_id")).count()
    seen_before = ids_seen_in_other_batches(
        spark, root, EXPENSES_SILVER, clean, "exp_id", batch_date
    )

    info = {"run_id": run_id, "batch_date": batch_date, "table_name": EXPENSES_SILVER}
    results = [
        row_count_record(clean, layer="silver", **info),
        schema_result(clean, EXPECTED_SCHEMA, **info),
        check_not_null(clean, "exp_id", layer="silver", **info),
        build_result(
            "unique_exp_id", "ERROR", unique_key_violations(clean, "exp_id"), valid_count, **info
        ),
        check_zero_null_eur(clean, "amount_eur", layer="silver", **info),
        build_result(
            "row_reconciliation",
            "ERROR",
            abs(read_count - valid_count - quarantined_count),
            read_count,
            **info,
        ),
        # Team definition (§6): every quarantined row, duplicates included, as for timesheets.
        # Expenses carry ~9% duplicates by design, so this WARNs most days; `duplicate_rate`
        # below reports the duplicate share on its own.
        quarantine_ratio_result(quarantined_count, read_count, **info),
        build_result(
            "duplicate_rate",
            "WARN",
            duplicates,
            read_count,
            failed=read_count > 0 and duplicates / read_count > MAX_DUPLICATE_RATE,
            **info,
        ),
        build_result("cross_batch_duplicate_exp_id", "WARN", seen_before, valid_count, **info),
    ]

    # Quarantine and audit first, then the gate, then Silver: a failed gate leaves Silver as it was.
    replace_partition(
        spark, quarantine, join_path(root, "silver_quarantine", QUARANTINE_NAME), batch_date
    )
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    replace_partition(spark, clean, join_path(root, "silver", EXPENSES_SILVER), batch_date)
    clean.unpersist()
    quarantine.unpersist()

    print(f"{EXPENSES_SILVER} {batch_date}: {valid_count} rows, {quarantined_count} quarantined")
    return {"read": read_count, "valid": valid_count, "quarantined": quarantined_count}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_expenses for one batch date.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-expenses")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
