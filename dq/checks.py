"""Student Data Quality check skeletons.

TODO: Implement the full Bronze, Silver, and Gold DQ rule suite defined in
`docs/STUDENT_ASSIGNMENT.md` (Section 4.3) and `docs/SANITY_CHECKS.md`.
Each function should return a `DQCheckResult` from `dq.framework`.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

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
    """TODO: Verify uniqueness of primary/composite keys (e.g. `(emp_id, valid_from)`)."""
    raise NotImplementedError("TODO: Implement check_unique_key in dq/checks.py")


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
    """TODO: Verify no overlapping [valid_from, valid_to] intervals per emp_id."""
    raise NotImplementedError("TODO: Implement check_scd2_no_overlaps in dq/checks.py")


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
    missing = df[eur_column].isNull() | F.isnan(df[eur_column])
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
    """TODO: Emit WARN when quarantined_count / (valid_count + quarantined_count) > max_ratio."""
    raise NotImplementedError("TODO: Implement check_quarantine_ratio in dq/checks.py")
