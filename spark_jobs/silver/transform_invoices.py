"""Silver invoices: parse both date formats, check projects, keep credit notes, convert to EUR.

Reads bronze/invoices for one batch date and replaces that partition of silver/silver_invoices.

- Dates: `issued_at` / `paid_at` arrive as ISO `YYYY-MM-DD` or European `DD.MM.YYYY` strings and
  become `issued_date` / `paid_date` (`DATE`). A value matching neither format is quarantined
  (`invalid_date`), never NULLed. `paid_at = NULL` is an open invoice and stays valid.
- Credit notes: a negative `amount` is valid. `is_credit_note = true`, and `amount_eur` /
  `net_amount_eur` keep the sign, so `SUM(amount_eur)` is net revenue (SANITY_CHECKS.md §3).
- Referential integrity: a `left_anti` join against `silver_projects` finds invoices whose project
  is unknown; they go to quarantine (`orphan_project_id`) and are counted by a WARN, the same rule
  CRM uses for unknown clients.
- EUR: `amount * rate` from `silver_fx_rates_daily` on `issued_date` (EUR = 1.0). A missing rate
  leaves `amount_eur` NULL, so the hard `zero_null_amount_eur` check stops the run.
- Other quarantine reasons: `malformed_record`, `missing_inv_id`, `invalid_amount` (non-numeric,
  NaN or infinite), `invalid_currency`, `duplicate_inv_id` (latest ingest, then file, then the
  row hash).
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
    add_rate_to_eur,
    corrupt_text,
    ids_seen_in_other_batches,
    is_corrupt,
    is_finite,
    parse_iso_or_eu_date,
    read_silver_table,
    row_hash,
    schema_result,
    unique_key_violations,
)
from spark_jobs.silver.transform_fx_rates import FX_RATES_SILVER

INVOICES_SILVER = "silver_invoices"
PROJECTS_SILVER = "silver_projects"
QUARANTINE_NAME = "invoices"
RAW_COLUMNS = ["inv_id", "client_id", "project_id", "amount", "currency", "issued_at", "paid_at"]
EXPECTED_SCHEMA = {
    "inv_id": "string",
    "client_id": "string",
    "project_id": "string",
    "amount": "double",
    "currency": "string",
    "issued_date": "date",
    "paid_date": "date",
    "is_credit_note": "boolean",
    "rate_to_eur": "double",
    "amount_eur": "double",
    "net_amount_eur": "double",
    "_batch_date": "date",
}


def build_invoices(
    bronze: DataFrame, fx: DataFrame, projects: DataFrame, batch_date: str
) -> tuple[DataFrame, DataFrame]:
    """Return (Silver rows, quarantine rows) for one batch date."""
    as_of = F.to_date(F.lit(validate_batch_date(batch_date)))
    batch = bronze.where(F.col("_batch_date") == as_of)
    batch = batch.withColumn("_is_corrupt", is_corrupt(batch)).withColumn(
        "_corrupt_text", corrupt_text(batch)
    )

    # Referential integrity against silver_projects (a NULL project_id never matches: orphan).
    known = projects.select("project_id").distinct()
    orphans = batch.join(known, on="project_id", how="left_anti")
    matched = batch.join(known, on="project_id", how="left_semi")
    batch = orphans.withColumn("_orphan", F.lit(True)).unionByName(
        matched.withColumn("_orphan", F.lit(False))
    )

    amount = F.col("amount").cast("double")
    issued_date = parse_iso_or_eu_date(F.col("issued_at"))
    paid_date = parse_iso_or_eu_date(F.col("paid_at"))
    reasons = F.array_compact(
        F.array(
            F.when(F.col("_is_corrupt"), F.lit("malformed_record")),
            F.when(F.col("inv_id").isNull() | (F.trim("inv_id") == ""), F.lit("missing_inv_id")),
            F.when(~is_finite(amount), F.lit("invalid_amount")),
            F.when(
                F.col("currency").isNull() | ~F.col("currency").isin(*VALID_CURRENCIES),
                F.lit("invalid_currency"),
            ),
            F.when(
                issued_date.isNull() | (F.col("paid_at").isNotNull() & paid_date.isNull()),
                F.lit("invalid_date"),
            ),
            F.when(F.col("_orphan") & ~F.col("_is_corrupt"), F.lit("orphan_project_id")),
        )
    )
    checked = (
        batch.withColumn("dq_reasons", reasons)
        .withColumn("_valid", F.size("dq_reasons") == 0)
        .withColumn("_row_hash", row_hash(*RAW_COLUMNS))
    )
    by_inv_id = Window.partitionBy("inv_id", "_valid").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc(), F.col("_row_hash").desc()
    )
    checked = checked.withColumn("_rn", F.row_number().over(by_inv_id)).withColumn(
        "dq_reasons",
        F.when(F.col("_valid") & (F.col("_rn") > 1), F.array(F.lit("duplicate_inv_id"))).otherwise(
            F.col("dq_reasons")
        ),
    )

    kept = checked.where(F.size("dq_reasons") == 0).select(
        "inv_id",
        "client_id",
        "project_id",
        amount.alias("amount"),
        "currency",
        issued_date.alias("issued_date"),
        paid_date.alias("paid_date"),
        (amount < 0).alias("is_credit_note"),
        "_batch_date",
    )
    clean = (
        add_rate_to_eur(kept, "issued_date", "currency", fx)
        .withColumn("amount_eur", F.col("amount") * F.col("rate_to_eur"))
        .withColumn("net_amount_eur", F.col("amount_eur"))
        .select(*EXPECTED_SCHEMA)
    )
    quarantine = checked.where(F.size("dq_reasons") > 0).select(
        *RAW_COLUMNS,
        F.col("_corrupt_text").alias("_corrupt_record"),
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
    bronze = spark.read.format("delta").load(join_path(root, "bronze", "invoices"))
    fx = read_silver_table(spark, root, FX_RATES_SILVER)
    projects = read_silver_table(spark, root, PROJECTS_SILVER)

    read_count = bronze.where(F.col("_batch_date") == F.to_date(F.lit(batch_date))).count()
    clean, quarantine = build_invoices(bronze, fx, projects, batch_date)
    clean, quarantine = clean.cache(), quarantine.cache()
    valid_count, quarantined_count = clean.count(), quarantine.count()
    orphans = quarantine.where(F.array_contains("dq_reasons", "orphan_project_id")).count()
    duplicates = quarantine.where(F.array_contains("dq_reasons", "duplicate_inv_id")).count()
    seen_before = ids_seen_in_other_batches(
        spark, root, INVOICES_SILVER, clean, "inv_id", batch_date
    )

    info = {"run_id": run_id, "batch_date": batch_date, "table_name": INVOICES_SILVER}
    results = [
        row_count_record(clean, layer="silver", **info),
        schema_result(clean, EXPECTED_SCHEMA, **info),
        check_not_null(clean, "inv_id", layer="silver", **info),
        build_result(
            "unique_inv_id", "ERROR", unique_key_violations(clean, "inv_id"), valid_count, **info
        ),
        check_zero_null_eur(clean, "amount_eur", layer="silver", **info),
        check_zero_null_eur(clean, "net_amount_eur", layer="silver", **info),
        build_result(
            "row_reconciliation",
            "ERROR",
            abs(read_count - valid_count - quarantined_count),
            read_count,
            **info,
        ),
        # Team definition (§6): every quarantined row, duplicates included; duplicates also get
        # their own `duplicate_rate` WARN below.
        quarantine_ratio_result(quarantined_count, read_count, **info),
        build_result(
            "duplicate_rate",
            "WARN",
            duplicates,
            read_count,
            failed=read_count > 0 and duplicates / read_count > MAX_DUPLICATE_RATE,
            **info,
        ),
        build_result("orphan_project_id", "WARN", orphans, read_count, **info),
        build_result("cross_batch_duplicate_inv_id", "WARN", seen_before, valid_count, **info),
    ]

    # Quarantine and audit first, then the gate, then Silver: a failed gate leaves Silver as it was.
    replace_partition(
        spark, quarantine, join_path(root, "silver_quarantine", QUARANTINE_NAME), batch_date
    )
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    replace_partition(spark, clean, join_path(root, "silver", INVOICES_SILVER), batch_date)
    clean.unpersist()
    quarantine.unpersist()

    print(f"{INVOICES_SILVER} {batch_date}: {valid_count} rows, {quarantined_count} quarantined")
    return {"read": read_count, "valid": valid_count, "quarantined": quarantined_count}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_invoices for one batch date.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-invoices")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
