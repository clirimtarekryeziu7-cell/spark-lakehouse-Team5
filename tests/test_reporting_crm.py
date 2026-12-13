"""Tests for dashboard view 3 (CRM Client Engagement), without Spark or the Delta extension."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting import db  # noqa: E402

APP = str(Path(__file__).resolve().parents[1] / "reporting" / "app.py")

# client_id, tier, event_type, date, events, avg ms, p95 ms, samples, 429s, critical, pipeline
ROWS = """
('VIP_CORP_001', 'Enterprise', 'api_call', DATE '2026-01-01', 6, 100, 150, 6, 1, 0, 0),
('CLI_0002', 'Gold', 'api_call', DATE '2026-01-01', 2, 500, 600, 2, 0, 0, 0),
('CLI_0002', 'Gold', 'support_ticket', DATE '2026-01-02', 1, NULL, NULL, 0, 0, 1, 0),
('CLI_0002', 'Gold', 'contract_renewal', DATE '2026-01-02', 1, NULL, NULL, 0, 0, 0, 2500)
"""


@pytest.fixture
def mart(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A tiny `gold_client_engagement`, stored as Parquet in place of the Delta table."""
    table = tmp_path / "gold" / "gold_client_engagement"
    (table / "_delta_log").mkdir(parents=True)
    with db.duckdb.connect(":memory:") as conn:
        conn.execute(
            f"COPY (SELECT * FROM (VALUES {ROWS}) t(client_id, client_tier, event_type, "
            "event_date, event_count, avg_api_latency_ms, p95_api_latency_ms, "
            "latency_sample_count, rate_limited_count, critical_ticket_count, "
            f"pipeline_arr_delta_eur)) TO '{(table / 'data.parquet').as_posix()}' (FORMAT parquet)"
        )
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    monkeypatch.setattr(db, "_connect_with_delta", lambda: db.duckdb.connect(":memory:"))
    monkeypatch.setattr(
        db, "_delta_scan_sql", lambda path: f"read_parquet('{(path / 'data.parquet').as_posix()}')"
    )


def _metrics(app: AppTest) -> dict[str, str]:
    return {m.label: m.value for m in app.tabs[3].metric}


def test_kpis_for_all_clients(mart: None) -> None:
    app = AppTest.from_file(APP, default_timeout=30).run()
    assert not app.exception
    assert not app.error
    assert _metrics(app) == {
        "Events": "10",
        "VIP_CORP_001 share": "60.0%",
        "Critical tickets": "1",
        "Avg API latency": "200 ms",  # (6 x 100 + 2 x 500) / 8, not the mean of 100 and 500
        "Rate limited (429)": "1",
        "Open pipeline ARR": "EUR 2,500",
    }
    top = app.tabs[3].dataframe[0].value
    assert top["Client"].tolist() == ["VIP_CORP_001", "CLI_0002"]
    assert top["Events"].tolist() == [6, 4]
    assert top["Critical tickets"].tolist() == [0, 1]
    assert top["Avg API latency (ms)"].tolist() == [100, 500]


def test_client_filter_adds_p95_and_drops_vip_share(mart: None) -> None:
    app = AppTest.from_file(APP, default_timeout=30).run()
    app.selectbox(key="crm_client").set_value("CLI_0002").run()
    assert not app.error
    metrics = _metrics(app)
    assert (metrics["Events"], metrics["Avg API latency"]) == ("4", "500 ms")
    assert "VIP_CORP_001 share" not in metrics
    assert len(app.tabs[3].dataframe) == 0  # a top list of one client says nothing
    assert "API latency per day (average and p95)" in [m.value for m in app.tabs[3].markdown][-4:]


def test_tier_filter_without_rows_says_so(mart: None) -> None:
    app = AppTest.from_file(APP, default_timeout=30).run()
    app.multiselect(key="crm_tiers").set_value(["Gold"]).run()
    app.selectbox(key="crm_client").set_value("VIP_CORP_001").run()
    assert not app.error
    assert [i.value for i in app.tabs[3].info] == ["No events match these filters."]
