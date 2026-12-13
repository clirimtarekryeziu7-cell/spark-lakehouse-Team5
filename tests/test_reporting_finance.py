"""Smoke tests for dashboard view 1 (Finance & Project Profitability), no Spark needed.

The Gold tables are small Parquet files standing in for Delta: CI runs offline, without the
DuckDB Delta extension, so the table scan is faked the same way as in `test_reporting_app.py`.
"""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
import pandas as pd  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting import db  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
APP = str(REPO / "reporting" / "app.py")
FINANCE_TAB = 1


def _project_row(project_id, month, invoiced, credit, labor, budget=10_000.0, status="Active"):
    net = invoiced + credit
    return {
        "project_id": project_id,
        "year_month": month,
        "client_id": "CLI_1",
        "project_status": status,
        "budget_eur": budget,
        "invoiced_revenue_eur": invoiced,
        "credit_notes_eur": credit,
        "net_revenue_eur": net,
        "invoice_count": 1,
        "credit_note_count": 1 if credit else 0,
        "billable_hours": labor / 50,
        "labor_cost_eur": labor,
        "gross_margin_eur": net - labor,
        "gross_margin_pct": (net - labor) / net * 100 if net >= 0.01 else None,
        "budget_utilization_pct": labor / budget * 100,
        "employee_count": 1,
        "cumulative_labor_cost_eur": labor,
        "cumulative_budget_utilization_pct": labor / budget * 100,
    }


PROJECTS = pd.DataFrame(
    [
        _project_row("PRJ_1", "2026-01", 5000.0, -500.0, 1000.0),
        _project_row("PRJ_1", "2026-02", 3000.0, 0.0, 12000.0),  # over budget
        _project_row("PRJ_2", "2026-01", 0.0, -300.0, 200.0, status="Completed"),  # credit only
    ]
)
DEPARTMENTS = pd.DataFrame(
    [
        {
            "department": d,
            "category": c,
            "year_month": "2026-01",
            "total_expense_eur": amount,
            "expense_count": 2,
            "headcount": 3,
            "billable_hours": 300.0,
            "available_hours": 400.0,
            "billable_utilization_pct": 75.0,
        }
        for d, c, amount in [("Data", "Training", 100.0), ("Data", "Travel", 50.0)]
    ]
)


def _write(root: Path, table: str, df: pd.DataFrame) -> None:
    path = root / "gold" / table
    (path / "_delta_log").mkdir(parents=True)
    df.to_parquet(path / "part-0.parquet", index=False)


@pytest.fixture(autouse=True)
def lakehouse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    monkeypatch.setattr(db, "_connect_with_delta", lambda: db.duckdb.connect(":memory:"))
    monkeypatch.setattr(
        db, "_delta_scan_sql", lambda path: f"read_parquet('{path.as_posix()}/*.parquet')"
    )
    return tmp_path


def _finance_tab():
    app = AppTest.from_file(APP, default_timeout=60).run()
    assert not app.exception
    return app, app.tabs[FINANCE_TAB]


def test_finance_view_says_which_tables_are_missing() -> None:
    _, tab = _finance_tab()
    assert "gold/gold_project_profitability" in tab.info[0].value


def test_finance_view_renders_with_gold_tables(lakehouse: Path) -> None:
    _write(lakehouse, "gold_project_profitability", PROJECTS)
    _write(lakehouse, "gold_department_finance", DEPARTMENTS)

    app, tab = _finance_tab()

    assert not app.error
    metrics = {m.label: m.value for m in tab.metric}
    assert metrics["Net revenue"] == "€7,200"  # 4,500 + 3,000 − 300
    assert metrics["Credit notes"] == "−€800"
    assert metrics["Labour cost (point-in-time)"] == "€13,200"
    assert metrics["Gross margin"] == "−€6,000"
    assert len(tab.get("vega_lite_chart")) == 3


def test_status_filter_narrows_the_numbers(lakehouse: Path) -> None:
    _write(lakehouse, "gold_project_profitability", PROJECTS)

    app, _ = _finance_tab()
    app.multiselect(key="finance_status").set_value(["Completed"]).run()

    metrics = {m.label: m.value for m in app.tabs[FINANCE_TAB].metric}
    assert metrics["Net revenue"] == "−€300"
    assert metrics["Gross margin"] == "−€500"
    # Negative net revenue: no margin % (it would show a loss as a profit).
    assert metrics["Gross margin %"] == "–"
