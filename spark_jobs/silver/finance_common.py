"""Helpers shared by the Silver Finance jobs (FX rates, expenses, invoices)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.framework import DQCheckResult
from spark_jobs.common.io import CORRUPT_RECORD_COL, path_exists
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.crm_checks import build_result

VALID_CURRENCIES = ("EUR", "USD", "CZK")
# fx_rates delivers every ordered pair of the three currencies (6 pairs a day).
EXPECTED_FX_PAIRS = tuple((a, b) for a in VALID_CURRENCIES for b in VALID_CURRENCIES if a != b)
VALID_EXPENSE_CATEGORIES = (
    "Cloud Infrastructure",
    "Software Licenses",
    "Travel & Lodging",
    "Training",
    "Hardware",
    "Office & Events",
    "Subcontractors",
)
MAX_DUPLICATE_RATE = 0.15  # expenses have 4.0-14.9% duplicates a day by design
NULL_MARKER = "\u0000NULL"
ISO_DATE = r"^\d{4}-\d{2}-\d{2}$"
EU_DATE = r"^\d{2}\.\d{2}\.\d{4}$"


def parse_iso_date(col: Column) -> Column:
    """`YYYY-MM-DD` to DATE; anything else gives NULL instead of failing the job.

    The regex comes first because Spark's default parser policy raises on some inputs
    (e.g. `2026-1-2`) rather than returning NULL.
    """
    text = F.trim(col)
    return F.when(text.rlike(ISO_DATE), F.to_date(text, "yyyy-MM-dd")).otherwise(
        F.lit(None).cast("date")
    )


def parse_iso_or_eu_date(col: Column) -> Column:
    """`YYYY-MM-DD` or `DD.MM.YYYY` to DATE; anything else gives NULL."""
    text = F.trim(col)
    return (
        F.when(text.rlike(ISO_DATE), F.to_date(text, "yyyy-MM-dd"))
        .when(text.rlike(EU_DATE), F.to_date(text, "dd.MM.yyyy"))
        .otherwise(F.lit(None).cast("date"))
    )


def is_finite(col: Column) -> Column:
    """True for a real number: not NULL, NaN or +/-Infinity (`"1e400"` casts to Infinity)."""
    return (
        col.isNotNull()
        & ~F.isnan(col)
        & (col != F.lit(float("inf")))
        & (col != F.lit(float("-inf")))
    )


def read_silver_table(spark: SparkSession, root: str, table: str) -> DataFrame:
    """Read a Silver Delta table (all partitions); fail clearly if it has not been built yet."""
    path = join_path(root, "silver", table)
    if not path_exists(spark, path):
        raise RuntimeError(f"{table} has not been built yet (missing {path}); run its job first")
    return spark.read.format("delta").load(path)


def is_corrupt(df: DataFrame) -> Column:
    """True when Bronze kept the row as a malformed record."""
    if CORRUPT_RECORD_COL in df.columns:
        return F.col(CORRUPT_RECORD_COL).isNotNull()
    return F.lit(False)


def corrupt_text(df: DataFrame) -> Column:
    """The raw malformed text kept by Bronze (NULL when the table has no such column)."""
    if CORRUPT_RECORD_COL in df.columns:
        return F.col(CORRUPT_RECORD_COL)
    return F.lit(None).cast("string").alias(CORRUPT_RECORD_COL)


def row_hash(*columns: str) -> Column:
    """SHA-256 of the raw values: unique per distinct row, so it ends every dedup ordering.

    NULLs are replaced by a marker first, so ("a", NULL, "b") and ("a", "b", NULL) differ.
    """
    values = [F.coalesce(F.col(c).cast("string"), F.lit(NULL_MARKER)) for c in columns]
    return F.sha2(F.concat_ws("||", *values), 256)


def add_rate_to_eur(df: DataFrame, date_col: str, currency_col: str, fx: DataFrame) -> DataFrame:
    """Add `rate_to_eur` for the row's own date: 1.0 for EUR, else the rate; NULL if none exists.

    `fx` is silver_fx_rates_daily, where 1 unit of `currency_from` = `rate` units of `currency_to`.
    So the EUR value of an amount is `amount * rate` on the (<currency> -> EUR) row.
    """
    rates = fx.where(F.col("currency_to") == "EUR").select(
        F.col("calendar_date").alias("_fx_date"),
        F.col("currency_from").alias("_fx_currency"),
        F.col("rate").alias("_fx_rate"),
    )
    joined = df.join(
        rates,
        (F.col(date_col) == F.col("_fx_date")) & (F.col(currency_col) == F.col("_fx_currency")),
        how="left",
    )
    rate = F.when(F.col(currency_col) == "EUR", F.lit(1.0)).otherwise(F.col("_fx_rate"))
    return joined.withColumn("rate_to_eur", rate).drop("_fx_date", "_fx_currency", "_fx_rate")


def schema_result(
    df: DataFrame, expected: dict[str, str], *, run_id: str, batch_date: str, table_name: str
) -> DQCheckResult:
    """Hard check: every expected column exists with the expected Spark type (`simpleString`)."""
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    wrong = sum(1 for name, dtype in expected.items() if actual.get(name) != dtype)
    return build_result(
        "expected_schema",
        "ERROR",
        wrong,
        len(expected),
        run_id=run_id,
        batch_date=batch_date,
        table_name=table_name,
    )


def unique_key_violations(df: DataFrame, *keys: str) -> int:
    """Number of rows beyond the first for each key (0 when the key is unique)."""
    return df.count() - df.select(*keys).distinct().count()


def ids_seen_in_other_batches(
    spark: SparkSession, root: str, table: str, df: DataFrame, key: str, batch_date: str
) -> int:
    """How many of this batch's keys already exist in another `_batch_date` of the Silver table.

    Dedup runs within one batch (ids embed the date); this WARN shows if that assumption breaks.
    """
    path = join_path(root, "silver", table)
    if not path_exists(spark, path):
        return 0
    others = (
        spark.read.format("delta")
        .load(path)
        .where(F.col("_batch_date") != F.to_date(F.lit(batch_date)))
        .select(key)
        .distinct()
    )
    return df.join(others, on=key, how="left_semi").count()
