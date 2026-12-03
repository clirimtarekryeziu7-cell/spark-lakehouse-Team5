"""DQ check results shared by the CRM Silver jobs (`silver_projects`, `silver_crm_events`)."""

from __future__ import annotations

from datetime import date, datetime, timezone

from dq.framework import DQCheckResult

MAX_QUARANTINE_RATIO = 0.08


def build_result(
    check_name: str,
    severity: str,
    failed_count: int,
    total_count: int,
    *,
    run_id: str,
    batch_date: str,
    table_name: str,
    failed: bool | None = None,
) -> DQCheckResult:
    """Build a Silver `DQCheckResult`; by default any `failed_count > 0` fails the check."""
    is_failed = failed_count > 0 if failed is None else failed
    status = "PASS" if not is_failed else ("WARN" if severity == "WARN" else "FAIL")
    return DQCheckResult(
        run_id=run_id,
        batch_date=date.fromisoformat(batch_date),
        layer="silver",
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        status=status,
        failed_count=int(failed_count),
        total_count=int(total_count),
        checked_at=datetime.now(timezone.utc),
    )


def quarantine_ratio_result(quarantined: int, total: int, **info: str) -> DQCheckResult:
    """Soft check: warn when more than 8% of a batch is quarantined (assignment §4.3)."""
    over = total > 0 and quarantined / total > MAX_QUARANTINE_RATIO
    return build_result("quarantine_ratio", "WARN", quarantined, total, failed=over, **info)
