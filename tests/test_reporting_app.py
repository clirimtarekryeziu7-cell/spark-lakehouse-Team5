"""Smoke tests for the dashboard frame (no Spark needed)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting import db, ui  # noqa: E402
from reporting.views import crm  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
APP = str(REPO / "reporting" / "app.py")


@pytest.fixture(autouse=True)
def empty_lakehouse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    return tmp_path


def test_app_loads_without_any_table() -> None:
    app = AppTest.from_file(APP, default_timeout=30).run()
    assert not app.exception
    assert not app.error
    assert [tab.label for tab in app.tabs] == [
        "Home / Overview",
        "1. Finance & Profitability",
        "2. HR, Attrition & eNPS",
        "3. CRM Engagement",
        "4. Pipeline & DQ Health",
    ]


def test_a_broken_view_does_not_break_the_others(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken() -> None:
        raise ValueError("boom")

    monkeypatch.setattr(crm, "render", broken)
    app = AppTest.from_file(APP, default_timeout=30).run()
    assert not app.exception
    assert [e.value for e in app.error] == ["This view failed to load: ValueError: boom"]
    assert len(app.tabs[4].subheader) == 1  # the view after it still rendered


def test_query_delta_fills_tables_and_params(
    empty_lakehouse: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The table scan itself is faked: CI runs offline, without the DuckDB Delta extension.
    sql = "SELECT n, {'a': 1} AS s FROM {t} WHERE n > ? AND regexp_matches(n::TEXT, '[0-9]{1}')"
    assert db.query_delta(sql, [1], t="gold/demo") is None  # not built yet

    (empty_lakehouse / "gold" / "demo" / "_delta_log").mkdir(parents=True)
    monkeypatch.setattr(db, "_connect_with_delta", lambda: db.duckdb.connect(":memory:"))
    monkeypatch.setattr(db, "_delta_scan_sql", lambda path: "(SELECT unnest([1, 2, 3]) AS n)")
    assert db.query_delta(sql, [1], t="gold/demo")["n"].tolist() == [2, 3]


def test_tables_ready_names_the_missing_tables(
    empty_lakehouse: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shown: list[str] = []
    monkeypatch.setattr(ui.st, "info", shown.append)
    (empty_lakehouse / "gold" / "a" / "_delta_log").mkdir(parents=True)
    assert ui.tables_ready("gold/a")
    assert not ui.tables_ready("gold/a", "gold/b")
    assert shown == ["Not built yet: `gold/b`"]
