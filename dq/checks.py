"""Reusable data quality checks for the Bronze, Silver and Gold jobs.

The rules come from `docs/STUDENT_ASSIGNMENT.md` (Section 4.3); which table uses which check is
listed in `docs/architecture.md` §6. Each function returns a `DQCheckResult` from `dq.framework`.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from dq.framework import DQCheckResult


def _parse_batch_date(value: str | date) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(value)


def _status(failed: bool, severity: str) -> str:
    if not failed:
        return "PASS"
    return "WARN" if severity.upper() == "WARN" else "FAIL"


def row_count_record(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
) -> DQCheckResult:
    """Informational `row_count` record (always PASS) so reporting can chart rows per batch."""
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name="row_count",
        severity="INFO",
        status="PASS",
        failed_count=0,
        total_count=df.count(),
        checked_at=datetime.now(timezone.utc),
    )


def check_corrupt_records(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    corrupt_column: str = "_corrupt_record",
    severity: str = "WARN",
) -> DQCheckResult:
    """Count malformed source rows kept in `_corrupt_record` (soft check by default).

    Bronze keeps malformed lines instead of dropping them; this surfaces how many there are
    so they show up in `dq_audit_results` and are quarantined in Silver.
    """
    total_count = df.count()
    failed_count = df.filter(df[corrupt_column].isNotNull()).count() if total_count else 0
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name="corrupt_records",
        severity=severity.upper(),
        status=_status(failed_count > 0, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_unique_key(
    df: DataFrame,
    key_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify `key_columns` uniquely identify each row; NULL key parts also count as failures.

    `failed_count` = rows whose key is NULL or appears more than once.
    """
    keys = list(key_columns)
    total_count = df.count()
    null_key = F.lit(False)
    for column in keys:
        null_key = null_key | F.col(column).isNull()
    null_rows = df.filter(null_key).count()
    dup_rows = (
        df.filter(~null_key)
        .groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .agg(F.coalesce(F.sum("count"), F.lit(0)))
        .first()[0]
    )
    failed_count = int(null_rows + dup_rows)
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name=f"unique_{'_'.join(keys)}",
        severity=severity.upper(),
        status=_status(failed_count > 0, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_expected_schema(
    df: DataFrame,
    expected: StructType,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify `df` has exactly the expected column names and data types (order ignored).

    `failed_count` = expected columns that are missing or have the wrong type, plus unexpected
    extra columns; `total_count` = number of expected columns. Nullability is not compared.
    """
    actual = {f.name: f.dataType for f in df.schema.fields}
    wanted = {f.name: f.dataType for f in expected.fields}
    mismatched = [n for n, t in wanted.items() if actual.get(n) != t]
    extra = [n for n in actual if n not in wanted]
    failed_count = len(mismatched) + len(extra)
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name="expected_schema",
        severity=severity.upper(),
        status=_status(failed_count > 0, severity),
        failed_count=failed_count,
        total_count=len(wanted),
        checked_at=datetime.now(timezone.utc),
    )


def check_non_empty_partition(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    allow_weekends_empty: bool = False,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify a mandatory partition (`df` = that partition's rows) is non-empty.

    With `allow_weekends_empty=True` (weekday-only `fx_rates`), an empty partition on a
    Saturday/Sunday passes. `failed_count` is 1 when the partition is wrongly empty, else 0;
    `total_count` is the partition's row count.
    """
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()
    is_weekend = parsed_date.weekday() >= 5
    failed = total_count == 0 and not (allow_weekends_empty and is_weekend)

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="non_empty_partition",
        severity=severity.upper(),
        status=_status(failed, severity),
        failed_count=1 if failed else 0,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify closed `[valid_from, valid_to]` intervals never overlap per `emp_id`.

    A row fails if `valid_from > valid_to` or if the next version (ordered by `valid_from`)
    starts on or before this row's `valid_to`. Rows with NULL `valid_from`/`valid_to` fail too.
    """
    order = Window.partitionBy("emp_id").orderBy("valid_from")
    flagged = df.withColumn("_next_from", F.lead("valid_from").over(order)).withColumn(
        "_bad",
        F.col("valid_from").isNull()
        | F.col("valid_to").isNull()
        | (F.col("valid_from") > F.col("valid_to"))
        | (F.col("_next_from").isNotNull() & (F.col("_next_from") <= F.col("valid_to"))),
    )
    total_count = df.count()
    failed_count = flagged.filter("_bad").count()
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name="scd2_no_overlaps",
        severity=severity.upper(),
        status=_status(failed_count > 0, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_scd2_single_current(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
    open_end: str = "9999-12-31",
) -> DQCheckResult:
    """Verify each `emp_id` has exactly one `is_current = true` version, and that `is_current`
    is true exactly when `valid_to` is the open-end sentinel.

    `failed_count` = employees with zero or several current versions, or with any version whose
    `is_current` disagrees with `valid_to = open_end`; `total_count` = distinct employees.
    """
    sentinel = F.to_date(F.lit(open_end))
    consistent = F.coalesce(F.col("is_current"), F.lit(False)) == F.coalesce(
        F.col("valid_to") == sentinel, F.lit(False)
    )
    per_emp = df.groupBy("emp_id").agg(
        F.sum(F.when(F.col("is_current"), 1).otherwise(0)).alias("_current"),
        F.sum(F.when(consistent, 0).otherwise(1)).alias("_inconsistent"),
    )
    total_count = per_emp.count()
    failed_count = per_emp.filter((F.col("_current") != 1) | (F.col("_inconsistent") > 0)).count()
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name="scd2_single_current",
        severity=severity.upper(),
        status=_status(failed_count > 0, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_zero_null_eur(
    df: DataFrame,
    eur_column: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Hard check: no NULL (or NaN) EUR amount after FX conversion (`failed_count` = such rows)."""
    total_count = df.count()
    missing = f"`{eur_column}` IS NULL OR isnan(`{eur_column}`)"
    failed_count = df.filter(missing).count() if total_count else 0
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name=f"zero_null_{eur_column}",
        severity=severity.upper(),
        status=_status(failed_count > 0, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_quarantine_ratio(
    valid_count: int,
    quarantined_count: int,
    *,
    max_ratio: float = 0.08,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Emit WARN when quarantined_count / (valid_count + quarantined_count) > max_ratio.

    `failed_count` = quarantined rows, `total_count` = valid + quarantined rows.
    """
    return check_rate(
        quarantined_count,
        valid_count + quarantined_count,
        check_name="quarantine_ratio",
        max_ratio=max_ratio,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_rate(
    failed_count: int,
    total_count: int,
    *,
    check_name: str,
    max_ratio: float = 0.0,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Generic soft metric: flag when `failed_count / total_count > max_ratio`.

    With the default `max_ratio=0.0`, any failed row raises the flag (count-style checks such
    as zombie timesheets). `total_count = 0` always passes.
    """
    ratio = failed_count / total_count if total_count else 0.0
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=severity.upper(),
        status=_status(ratio > max_ratio, severity),
        failed_count=int(failed_count),
        total_count=int(total_count),
        checked_at=datetime.now(timezone.utc),
    )
