"""Tests for dashboard view 4 on a small hand-computable audit table (no Spark needed)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
import pandas as pd  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting.views import dq_health  # noqa: E402

APP = str(Path(__file__).resolve().parents[1] / "reporting" / "app.py")
D1, D2 = "2026-01-01", "2026-01-02"
COLUMNS = [
    "run_id",
    "batch_date",
    "layer",
    "table_name",
    "check_name",
    "severity",
    "status",
    "failed_count",
    "total_count",
]
ROWS = [
    # Day 1: 100 timesheets, 20 quarantined; 50 invoices that Silver has not read.
    ("r1", D1, "bronze", "timesheets", "row_count", "INFO", "PASS", 0, 100),
    ("r1", D1, "bronze", "timesheets", "non_empty_partition", "ERROR", "PASS", 0, 100),
    ("r1", D1, "bronze", "invoices", "row_count", "INFO", "PASS", 0, 50),
    ("r1", D1, "bronze", "clients", "row_count", "INFO", "PASS", 0, 300),  # snapshot: left out
    ("r1", D1, "silver", "silver_timesheets", "quarantine_ratio", "WARN", "WARN", 20, 100),
    # Day 2: 40 timesheets, 1 quarantined; a Gold check fails.
    ("r2", D2, "bronze", "timesheets", "row_count", "INFO", "PASS", 0, 40),
    ("r2", D2, "silver", "silver_timesheets", "quarantine_ratio", "WARN", "PASS", 1, 40),
    ("r2", D2, "silver", "silver_timesheets", "unique_ts_id", "ERROR", "PASS", 0, 39),
    ("r2", D2, "gold", "gold_demo", "unique_key", "ERROR", "FAIL", 2, 10),
]


@pytest.fixture
def audit() -> pd.DataFrame:
    df = pd.DataFrame(ROWS, columns=COLUMNS)
    df["batch_date"] = pd.to_datetime(df["batch_date"])
    df["checked_at"] = pd.Timestamp("2026-01-03", tz="UTC")
    return df


def test_daily_rows_add_up_to_the_ingested_rows(audit: pd.DataFrame) -> None:
    rows = dq_health.daily_rows(audit)
    got = {
        (str(r.batch_date.date()), r.source): (
            r.ingested,
            r.kept,
            r.quarantined,
            r.pending,
            r.unaccounted,
        )
        for r in rows.itertuples()
    }
    assert got == {
        (D1, "timesheets"): (100, 80, 20, 0, 0),
        (D1, "invoices"): (50, 0, 0, 50, 0),
        (D2, "timesheets"): (40, 39, 1, 0, 0),
    }
    # Unread invoices have no rate at all, not a rate of 0%.
    rates = dq_health.quarantine_by_source(rows)
    assert rates[["source", "read", "quarantined", "rate"]].to_numpy().tolist() == [
        ["timesheets", 140, 21, 0.15]
    ]


def _silver_reads(audit: pd.DataFrame, total: int) -> pd.DataFrame:
    """Same audit, but Silver read `total` timesheets on day 1 (Bronze ingested 100)."""
    silver = (audit["table_name"] == "silver_timesheets") & (audit["batch_date"] == D1)
    return audit.assign(total_count=audit["total_count"].mask(silver, total))


@pytest.mark.parametrize("read, unaccounted", [(70, 30), (110, -10)])
def test_rows_silver_lost_are_not_called_pending(audit, read: int, unaccounted: int) -> None:
    row = dq_health.daily_rows(_silver_reads(audit, read)).query("source == 'timesheets'").iloc[0]
    assert (row["read"], row["pending"], row["unaccounted"]) == (read, 0, unaccounted)


def test_a_source_brings_all_its_tables() -> None:
    surveys = {"employee_surveys", "silver_survey_responses", "silver_survey_answers"}
    for name in surveys:
        assert dq_health.with_partner_tables([name]) == surveys
    assert dq_health.with_partner_tables(["silver_clients"]) == {"silver_clients"}


def test_findings_grid_and_history(audit: pd.DataFrame) -> None:
    findings = dq_health.open_findings(audit)
    assert findings[["table_name", "check_name", "status", "days"]].to_numpy().tolist() == [
        ["gold_demo", "unique_key", "FAIL", 1],  # failures before warnings
        ["silver_timesheets", "quarantine_ratio", "WARN", 1],
    ]

    grid = dq_health.status_grid(audit)
    # Bronze, Silver, Gold; `bronze.invoices` only has a row count, so no checks and no row.
    assert list(grid.index) == ["bronze.timesheets", "silver.silver_timesheets", "gold.gold_demo"]
    assert grid.loc["silver.silver_timesheets"].tolist() == [1, 0]
    assert pd.isna(grid.loc["gold.gold_demo"].iloc[0]) and grid.loc["gold.gold_demo"].iloc[1] == 2

    history = dq_health.run_history(audit)
    assert history[["run_id", "PASS", "WARN", "FAIL"]].to_numpy().tolist() == [
        ["r2", 2, 0, 1],
        ["r1", 1, 1, 0],
    ]


def test_days_that_never_ran_stay_blank(audit: pd.DataFrame) -> None:
    later = audit[audit["batch_date"] == D2].assign(batch_date=pd.Timestamp("2026-01-05"))
    grid = dq_health.status_grid(pd.concat([audit, later]))
    assert len(grid.columns) == 5
    assert grid[["2026-01-03", "2026-01-04"]].isna().all(axis=None)


@pytest.fixture
def app(audit: pd.DataFrame, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AppTest:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    dq_health._load_audit.clear()
    monkeypatch.setattr(dq_health, "tables_ready", lambda *paths: True)
    monkeypatch.setattr(dq_health, "query_delta", lambda sql, **tables: audit.copy())
    return AppTest.from_file(APP, default_timeout=60).run()


def _open_with(audit: pd.DataFrame, monkeypatch: pytest.MonkeyPatch) -> AppTest:
    """A fresh page on another audit table (use after the `app` fixture has set the rest up)."""
    dq_health._load_audit.clear()
    monkeypatch.setattr(dq_health, "query_delta", lambda sql, **tables: audit.copy())
    return AppTest.from_file(APP, default_timeout=60).run()


@pytest.mark.parametrize("read", [70, 110])
def test_lost_or_extra_rows_are_shown_as_an_error(app, audit, monkeypatch, read: int) -> None:
    assert not app.tabs[4].error
    app = _open_with(_silver_reads(audit, read), monkeypatch)
    # A crash also ends up in `error`, so check the text and that the page reached its end.
    assert ["did not read the same number" in e.value for e in app.tabs[4].error] == [True]
    assert app.tabs[4].expander[-1].label == "Runs"


def test_unexpected_status_and_layer_do_not_break_the_view(app, audit, monkeypatch) -> None:
    odd = audit.tail(1).assign(layer="platinum", table_name="odd", status="ERROR")
    app = _open_with(pd.concat([audit, odd]), monkeypatch)
    assert _tiles(app)["Failures"] == "2"  # an unknown status is not a pass


def test_long_periods_start_with_the_last_30_days(app, audit, monkeypatch) -> None:
    assert not app.tabs[4].toggle  # two days: nothing to shorten
    later = audit.tail(1).assign(batch_date=pd.Timestamp("2026-07-19"))
    app = _open_with(pd.concat([audit, later]), monkeypatch)
    captions = lambda: " ".join(c.value for c in app.tabs[4].caption)  # noqa: E731
    assert "2026-06-20 to 2026-07-19" in captions()
    app.toggle(key="dq_all_days").set_value(True).run()
    assert "2026-01-01 to 2026-07-19" in captions()
    assert not app.exception and not app.tabs[4].error


def _tiles(app: AppTest) -> dict[str, str]:
    assert not app.exception and not app.error
    return {m.label: m.value for m in app.tabs[4].metric}


def test_view_and_filters(app: AppTest) -> None:
    assert _tiles(app) == {
        "Batch days": "2",
        "Checks passed": "60.0%",  # 3 of 5; INFO rows are not checks
        "Warnings": "1",
        "Failures": "1",
        "Quarantine rate": "15.0%",
    }
    # Either name of a source selects its row volumes.
    for name in ("timesheets", "silver_timesheets"):
        app.multiselect(key="dq_tables").set_value([name]).run()
        assert _tiles(app)["Quarantine rate"] == "15.0%"
        assert _tiles(app)["Failures"] == "0"
        assert _tiles(app)["Warnings"] == "1"  # the Silver warning shows under both names
    app.multiselect(key="dq_tables").set_value([]).run()
    app.date_input(key="dq_dates").set_value((pd.Timestamp(D2).date(),) * 2).run()
    assert _tiles(app)["Quarantine rate"] == "2.5%"


def test_layer_filter_leaves_the_row_volumes_alone(app: AppTest) -> None:
    app.multiselect(key="dq_layers").set_value(["gold"]).run()  # Gold only has day 2
    tiles = _tiles(app)
    assert (tiles["Batch days"], tiles["Failures"]) == ("1", "1")
    assert tiles["Quarantine rate"] == "15.0%"


def test_view_survives_a_filter_without_matches(app: AppTest) -> None:
    app.multiselect(key="dq_layers").set_value(["gold"])
    app.multiselect(key="dq_tables").set_value(["timesheets"]).run()
    assert _tiles(app) == {}
    assert "No checks match these filters." in [i.value for i in app.tabs[4].info]
