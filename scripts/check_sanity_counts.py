"""Compare a lakehouse with the expected numbers of docs/SANITY_CHECKS.md (read-only, DuckDB).

    uv run python scripts/check_sanity_counts.py lakehouse/full200 --days 200
    uv run python scripts/check_sanity_counts.py lakehouse/full200 --days 14

--days 14 reads only batch dates up to 2026-01-14 from the date-partitioned tables, so it also works
on the 200-day lakehouse. Tables rebuilt from all dates (SCD2, Gold) are only checked with
--days 200.
Expected values come from SANITY_CHECKS §1 and, where it gives none, from docs/qa_verification.md.
Status: PASS, FAIL, INFO (no expected value), SKIP (table missing). Exit 1 if anything FAILs or
is skipped; `--allow-skip` accepts missing tables, e.g. a lakehouse without Finance Silver.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

LAST_14 = "2026-01-14"

# (table, rows 14 days, rows 200 days, batch dates 14, batch dates 200)
BRONZE = [
    ("clients", 300, 300, None, None),
    ("projects", 800, 800, None, None),
    ("survey_questions", 10, 10, None, None),
    ("employees", 16_800, 240_000, 14, 200),
    ("timesheets", 36_368, 507_382, 14, 200),
    ("fx_rates", 60, 852, 10, 142),
    ("invoices", 4_445, 62_480, 14, 200),
    ("expenses", 7_191, 101_491, 14, 200),
    ("crm_events", 42_507, 601_497, 14, 200),
    ("employee_surveys", 787, 2_059, 6, 16),
]
DAILY = [
    "employees",
    "timesheets",
    "fx_rates",
    "invoices",
    "expenses",
    "crm_events",
    "employee_surveys",
]
# Bronze table -> (Silver table, quarantine table): every Bronze row is in exactly one of them.
RECONCILE = {
    "timesheets": ("silver_timesheets", "timesheets"),
    "invoices": ("silver_invoices", "invoices"),
    "expenses": ("silver_expenses", "expenses"),
    "crm_events": ("silver_crm_events", "crm_events"),
    "employee_surveys": ("silver_survey_responses", "survey_responses"),
}
UNIQUE = {
    "silver_timesheets": "ts_id",
    "silver_invoices": "inv_id",
    "silver_expenses": "exp_id",
    "silver_crm_events": "event_id",
    "silver_survey_responses": "survey_id",
    "silver_clients": "client_id",
    "silver_projects": "project_id",
}


class Checker:
    def __init__(self, root: Path, days: int) -> None:
        self.root, self.days, self.rows = root, days, []
        self.db = duckdb.connect()
        self.db.execute("INSTALL delta; LOAD delta")

    def path(self, table: str) -> Path:
        return self.root / table

    def exists(self, *tables: str) -> bool:
        return all((self.path(t) / "_delta_log").is_dir() for t in tables)

    def scan(self, table: str, dated: bool = True) -> str:
        """SQL source; with --days 14 only the first 14 batch dates of a dated table."""
        src = f"delta_scan('{self.path(table).resolve().as_posix()}')"
        if self.days == 14 and dated:
            return f"(SELECT * FROM {src} WHERE _batch_date <= DATE '{LAST_14}')"
        return src

    def one(self, sql: str):
        return self.db.execute(sql).fetchone()[0]

    def check(self, area: str, name: str, tables: list[str], sql: str, expected=None) -> None:
        """`sql` gives one value; `expected` is a value, a (low, high) range or None (INFO)."""
        if not self.exists(*tables):
            missing = [t for t in tables if not self.exists(t)]
            self.rows.append((area, name, expected, "-", "SKIP", f"missing {', '.join(missing)}"))
            return
        try:
            value = self.one(sql)
        except duckdb.Error as error:
            self.rows.append((area, name, expected, "-", "FAIL", str(error).splitlines()[0][:90]))
            return
        if expected is None:
            status = "INFO"
        elif isinstance(expected, tuple):
            status = "PASS" if expected[0] <= value <= expected[1] else "FAIL"
        else:
            status = "PASS" if value == expected else "FAIL"
        self.rows.append((area, name, expected, value, status, ""))

    def pick(self, v14, v200):
        return v14 if self.days == 14 else v200


def bronze(c: Checker) -> None:
    total = 0
    for table, n14, n200, d14, d200 in BRONZE:
        t, expected = f"bronze/{table}", c.pick(n14, n200)
        total += expected
        # Full loads carry the date of their last load, so they are never filtered by date.
        c.check(
            "Bronze", f"{table} rows", [t], f"SELECT COUNT(*) FROM {c.scan(t, bool(d14))}", expected
        )
        if d14:
            c.check(
                "Bronze",
                f"{table} batch dates",
                [t],
                f"SELECT COUNT(DISTINCT _batch_date) FROM {c.scan(t)}",
                c.pick(d14, d200),
            )
        c.check(
            "Bronze",
            f"{table} rows without metadata",
            [t],
            f"SELECT COUNT(*) FROM {c.scan(t, bool(d14))} WHERE _batch_date IS NULL "
            "OR _ingested_at IS NULL OR _source_file IS NULL",
            0,
        )
    tables = [f"bronze/{t}" for t, *_ in BRONZE]
    dated = {f"bronze/{t}": bool(d14) for t, _, _, d14, _ in BRONZE}
    union = " UNION ALL ".join(f"SELECT COUNT(*) AS n FROM {c.scan(t, dated[t])}" for t in tables)
    c.check("Bronze", "all raw rows", tables, f"SELECT SUM(n) FROM ({union})", total)


def silver(c: Checker) -> None:
    for source, (table, quarantine) in RECONCILE.items():
        b, s, q = f"bronze/{source}", f"silver/{table}", f"silver_quarantine/{quarantine}"
        c.check(
            "Silver",
            f"{source}: Bronze rows = Silver + quarantine",
            [b, s, q],
            f"SELECT (SELECT COUNT(*) FROM {c.scan(b)}) - (SELECT COUNT(*) FROM {c.scan(s)}) "
            f"- (SELECT COUNT(*) FROM {c.scan(q)})",
            0,
        )
    for table, key in UNIQUE.items():
        t = f"silver/{table}"
        dated = table not in ("silver_clients", "silver_projects")
        c.check(
            "Silver",
            f"{table}: duplicate {key}",
            [t],
            f"SELECT COUNT(*) - COUNT(DISTINCT {key}) FROM {c.scan(t, dated)}",
            0,
        )

    ts, tq = "silver/silver_timesheets", "silver_quarantine/timesheets"
    c.check(
        "Silver",
        "timesheets valid rows",
        [ts],
        f"SELECT COUNT(*) FROM {c.scan(ts)}",
        c.pick((26_709, 26_711), None),
    )
    c.check(
        "Silver",
        "timesheets after a departure, quarantined",
        [tq],
        f"SELECT COUNT(*) FROM {c.scan(tq)} "
        "WHERE list_contains(dq_reasons, 'post_termination_entry')",
        c.pick(0, 4_035),
    )

    fx = "silver/silver_fx_rates_daily"
    c.check(
        "Silver",
        "fx rows on the calendar spine",
        [fx],
        f"SELECT COUNT(*) FROM {c.scan(fx)}",
        c.pick(84, 1_200),
    )
    c.check(
        "Silver", "fx NULL rates", [fx], f"SELECT COUNT(*) FROM {c.scan(fx)} WHERE rate IS NULL", 0
    )

    inv, iq = "silver/silver_invoices", "silver_quarantine/invoices"
    c.check(
        "Silver",
        "invoices: orphan projects quarantined",
        [iq],
        f"SELECT COUNT(*) FROM {c.scan(iq)} WHERE list_contains(dq_reasons, 'orphan_project_id')",
        c.pick(43, 648),
    )
    c.check(
        "Silver",
        "invoices: credit notes kept",
        [inv],
        f"SELECT COUNT(*) FROM {c.scan(inv)} WHERE amount < 0",
        c.pick(450, None),
    )
    c.check(
        "Silver",
        "invoices: open invoices kept",
        [inv],
        f"SELECT COUNT(*) FROM {c.scan(inv)} WHERE paid_date IS NULL",
        c.pick(1_335, None),
    )
    c.check(
        "Silver",
        "invoices: NULL amount_eur",
        [inv],
        f"SELECT COUNT(*) FROM {c.scan(inv)} WHERE amount_eur IS NULL",
        0,
    )

    ex, eq = "silver/silver_expenses", "silver_quarantine/expenses"
    c.check(
        "Silver",
        "expenses: distinct exp_id (Silver + quarantine)",
        [ex, eq],
        f"SELECT COUNT(DISTINCT exp_id) FROM (SELECT exp_id FROM {c.scan(ex)} "
        f"UNION ALL SELECT exp_id FROM {c.scan(eq)})",
        c.pick(6_552, 92_264),
    )
    c.check(
        "Silver",
        "expenses: NULL amount_eur",
        [ex],
        f"SELECT COUNT(*) FROM {c.scan(ex)} WHERE amount_eur IS NULL",
        0,
    )

    crm = "silver/silver_crm_events"
    c.check(
        "Silver",
        "crm_events rows",
        [crm],
        f"SELECT COUNT(*) FROM {c.scan(crm)}",
        c.pick(42_507, 601_497),
    )
    c.check(
        "Silver",
        "crm_events of VIP_CORP_001",
        [crm],
        f"SELECT COUNT(*) FROM {c.scan(crm)} WHERE client_id = 'VIP_CORP_001'",
        c.pick(19_151, 270_855),
    )
    c.check(
        "Silver",
        "crm_events without client_tier",
        [crm],
        f"SELECT COUNT(*) FROM {c.scan(crm)} WHERE client_tier IS NULL",
        0,
    )

    resp, aq = "silver/silver_survey_responses", "silver_quarantine/survey_answers"
    c.check(
        "Silver",
        "valid survey responses",
        [resp],
        f"SELECT COUNT(*) FROM {c.scan(resp)}",
        c.pick(742, 1_943),
    )
    c.check(
        "Silver",
        "survey answers out of range, quarantined",
        [aq],
        f"SELECT COUNT(*) FROM {c.scan(aq)}",
        c.pick(38, None),
    )
    for table, n in (("silver_clients", 300), ("silver_projects", 800)):
        c.check(
            "Silver",
            f"{table} rows",
            [f"silver/{table}"],
            f"SELECT COUNT(*) FROM {c.scan(f'silver/{table}', False)}",
            n,
        )


def employees(c: Checker) -> None:
    """Rebuilt from all dates: only meaningful on the full 200 days."""
    t = "silver/silver_employees_scd2"
    src = c.scan(t, dated=False)
    c.check("HR", "SCD2 versions", [t], f"SELECT COUNT(*) FROM {src}", 1_399)
    c.check("HR", "employees", [t], f"SELECT COUNT(DISTINCT emp_id) FROM {src}", 1_200)
    c.check(
        "HR",
        "versions with the same emp_id and valid_from",
        [t],
        f"SELECT COUNT(*) - COUNT(DISTINCT (emp_id, valid_from)) FROM {src}",
        0,
    )
    c.check(
        "HR",
        "departures",
        [t],
        f"SELECT COUNT(DISTINCT emp_id) FROM {src} WHERE termination_date IS NOT NULL",
        113,
    )
    c.check(
        "HR",
        "first departure",
        [t],
        f"SELECT CAST(MIN(termination_date) AS VARCHAR) FROM {src}",
        "2026-02-24",
    )
    c.check(
        "HR",
        "employees without exactly one current version",
        [t],
        f"SELECT COUNT(*) FROM (SELECT emp_id FROM {src} GROUP BY 1 "
        "HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1)",
        0,
    )
    c.check(
        "HR",
        "overlapping versions",
        [t],
        f"SELECT COUNT(*) FROM {src} a JOIN {src} b ON a.emp_id = b.emp_id "
        "AND a.valid_from < b.valid_from AND b.valid_from <= a.valid_to",
        0,
    )


def gold(c: Checker) -> None:
    def g(name: str) -> str:
        return f"gold/{name}"

    def s(name: str) -> str:
        return c.scan(f"silver/{name}")

    ce = g("gold_client_engagement")
    c.check(
        "Gold", "client_engagement rows", [ce], f"SELECT COUNT(*) FROM {c.scan(ce, False)}", 188_326
    )
    c.check(
        "Gold",
        "client_engagement events = Silver rows",
        [ce, "silver/silver_crm_events"],
        f"SELECT (SELECT SUM(event_count) FROM {c.scan(ce, False)}) "
        f"- (SELECT COUNT(*) FROM {s('silver_crm_events')})",
        0,
    )
    df = g("gold_department_finance")
    c.check(
        "Gold",
        "department_finance expenses = Silver rows",
        [df, "silver/silver_expenses"],
        f"SELECT (SELECT SUM(expense_count) FROM {c.scan(df, False)}) "
        f"- (SELECT COUNT(*) FROM {s('silver_expenses')})",
        0,
    )
    pp = g("gold_project_profitability")
    c.check(
        "Gold",
        "project_profitability revenue - Silver (EUR, rounded)",
        [pp, "silver/silver_invoices"],
        f"SELECT ROUND((SELECT SUM(net_revenue_eur) FROM {c.scan(pp, False)}) "
        f"- (SELECT SUM(amount_eur) FROM {s('silver_invoices')}), 2)",
        0,
    )
    c.check(
        "Gold",
        "project_profitability projects",
        [pp],
        f"SELECT COUNT(DISTINCT project_id) FROM {c.scan(pp, False)}",
    )
    hr = g("gold_hr_enps_analytics")
    c.check(
        "Gold",
        "hr_enps respondents = valid responses",
        [hr, "silver/silver_survey_responses"],
        f"SELECT (SELECT SUM(respondent_count) FROM {c.scan(hr, False)}) "
        f"- (SELECT COUNT(*) FROM {s('silver_survey_responses')})",
        0,
    )
    ch = g("gold_employee_churn_features")
    wave1 = f"(SELECT * FROM {c.scan(ch, False)} WHERE snapshot_wave = 1)"
    c.check("Gold", "churn wave 1 employees", [ch], f"SELECT COUNT(*) FROM {wave1}", 1_200)
    c.check(
        "Gold",
        "churn wave 1 cut-off",
        [ch],
        f"SELECT CAST(MIN(cutoff_date) AS VARCHAR) FROM {wave1}",
        "2026-01-17",
    )
    c.check(
        "Gold",
        "churn wave 1 labels still unknown",
        [ch],
        f"SELECT COUNT(*) FROM {wave1} WHERE churned_within_quarter IS NULL",
        0,
    )
    c.check(
        "Gold",
        "churn wave 1 leavers (about 40 from landing)",
        [ch],
        f"SELECT SUM(churned_within_quarter) FROM {wave1}",
        (35, 45),
    )
    at = g("gold_hr_attrition")
    c.check(
        "Gold",
        "hr_attrition windows not complete",
        [at],
        f"SELECT COUNT(*) FROM {c.scan(at, False)} WHERE NOT attrition_window_complete",
        0,
    )
    sc = g("gold_survey_comments")
    c.check("Gold", "survey_comments rows", [sc], f"SELECT COUNT(*) FROM {c.scan(sc, False)}")


def audit(c: Checker) -> None:
    a = "dq/dq_audit_results"
    src = f"delta_scan('{c.path(a).resolve().as_posix()}')"
    if c.days == 14:
        src = f"(SELECT * FROM {src} WHERE batch_date <= DATE '{LAST_14}')"
    c.check(
        "DQ",
        "failed ERROR checks",
        [a],
        f"SELECT COUNT(*) FROM {src} WHERE severity = 'ERROR' AND status = 'FAIL' "
        "AND table_name NOT LIKE 'gold_employee_churn_features_wave_%'",
        0,
    )
    # Churn snapshots of later waves are built by hand (runbook section 8), not by the DAG, and
    # fail on purpose when the data ends before their labels are complete. The DQ gate ignores
    # them for the same reason, so they are shown separately instead of hidden.
    c.check(
        "DQ",
        "failed ERROR checks of hand-built churn snapshots",
        [a],
        f"SELECT COUNT(*) FROM {src} WHERE severity = 'ERROR' AND status = 'FAIL' "
        "AND table_name LIKE 'gold_employee_churn_features_wave_%'",
    )
    c.check(
        "DQ",
        "same check twice for a table and date",
        [a],
        f"SELECT COUNT(*) FROM (SELECT 1 FROM {src} GROUP BY batch_date, layer, table_name, "
        "check_name HAVING COUNT(*) > 1)",
        0,
    )
    c.check(
        "DQ",
        "batch dates with Bronze results",
        [a],
        f"SELECT COUNT(DISTINCT batch_date) FROM {src} WHERE layer = 'bronze'",
        c.pick(14, 200),
    )
    c.check(
        "DQ",
        "batch dates with a timesheets quarantine_ratio",
        [a],
        f"SELECT COUNT(DISTINCT batch_date) FROM {src} WHERE table_name = 'silver_timesheets' "
        "AND check_name = 'quarantine_ratio'",
        c.pick(14, 200),
    )
    c.check(
        "DQ",
        "WARN results that did not pass",
        [a],
        f"SELECT COUNT(*) FROM {src} WHERE severity = 'WARN' AND status <> 'PASS'",
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("lakehouse", type=Path)
    parser.add_argument("--days", type=int, choices=(14, 200), default=200)
    parser.add_argument("--allow-skip", action="store_true", help="Exit 0 when tables are missing.")
    args = parser.parse_args()
    if not (args.lakehouse / "bronze").is_dir():
        sys.exit(f"{args.lakehouse} has no bronze folder: point to the lakehouse root.")
    c = Checker(args.lakehouse, args.days)
    bronze(c)
    silver(c)
    if args.days == 200:
        employees(c)
        gold(c)
    audit(c)

    width = max(len(r[1]) for r in c.rows)
    area = None
    for row_area, name, expected, value, status, note in c.rows:
        if row_area != area:
            print(f"\n{row_area}")
            area = row_area
        shown = (
            "-"
            if expected is None
            else (
                f"{expected[0]:,}-{expected[1]:,}"
                if isinstance(expected, tuple)
                else f"{expected:,}"
                if isinstance(expected, int)
                else str(expected)
            )
        )
        got = f"{value:,}" if isinstance(value, (int, float)) and value != "-" else str(value)
        print(f"  {status:4}  {name:<{width}}  expected {shown:>12}  got {got:>14}  {note}")
    counts = {s: sum(r[4] == s for r in c.rows) for s in ("PASS", "FAIL", "INFO", "SKIP")}
    print("\n" + ", ".join(f"{n} {s}" for s, n in counts.items()), f"({args.days} days)")
    # A missing table is no proof that the lakehouse is fine.
    return 1 if counts["FAIL"] or (counts["SKIP"] and not args.allow_skip) else 0


if __name__ == "__main__":
    sys.exit(main())
