"""Tests for `gold_client_engagement`: metrics, audit, re-run and the DQ gate."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.common.io import write_full_load
from spark_jobs.common.spark_session import join_path
from spark_jobs.gold import build_client_engagement as gold

BATCH_DATE = "2026-01-02"
DAY1 = date(2026, 1, 1)
DAY2 = date(2026, 1, 2)
SCHEMA = (
    "event_id string, client_id string, client_tier string, event_type string, event_date date, "
    "event_ts timestamp, latency_ms int, status_code int, severity string, "
    "opportunity_id string, stage string, arr_delta_eur double"
)


def event(
    event_type: str,
    day: date = DAY1,
    client: str | None = "CLI_0001",
    hour: int = 9,
    latency: int | None = None,
    status: int | None = None,
    severity: str | None = None,
    opp: str | None = None,
    stage: str | None = None,
    arr: float | None = None,
) -> tuple:
    ts = datetime(day.year, day.month, day.day, hour)
    event_id = f"{client}-{event_type}-{ts}-{opp}-{latency}-{severity}-{stage}-{arr}"
    values = (latency, status, severity, opp, stage, arr)
    return (event_id, client, "Gold", event_type, day, ts, *values)


def renewal(opp: str | None, stage: str, arr: float, **kwargs) -> tuple:
    return event("contract_renewal", opp=opp, stage=stage, arr=arr, **kwargs)


EVENTS = [
    event("api_call", latency=100, status=200),
    event("api_call", latency=300, status=429),
    event("api_call", status=200),  # no latency: counted as an event, left out of mean and p95
    event("api_call", day=DAY2, latency=50, status=200),
    event("support_ticket", severity="critical"),
    event("support_ticket", severity="high"),
    # OPP_1 moves on: only its newest event counts, on that day.
    renewal("OPP_1", "proposal", 1000.0),
    renewal("OPP_1", "negotiation", 1200.0, day=DAY2),
    # OPP_2 is signed later the same day, so none of it is still pipeline.
    renewal("OPP_2", "negotiation", 9000.0),
    renewal("OPP_2", "closed_won", 9000.0, hour=15),
    # The same opportunity id at another client is another opportunity.
    renewal("OPP_1", "discovery", 70.0, client="CLI_0002"),
    # Without an opportunity id, events cannot be linked, so each one counts.
    renewal(None, "proposal", 5.0),
    renewal(None, "proposal", 6.0),
    event("page_view", client="CLI_0002"),
]


def _silver(spark, lakehouse: Path, rows: list[tuple]) -> None:
    df = spark.createDataFrame(rows, SCHEMA)
    write_full_load(df, join_path(str(lakehouse), "silver", gold.SOURCE_TABLE))


def _read(spark, lakehouse: Path, *parts: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), *parts))


def _mart(spark, lakehouse: Path) -> dict:
    rows = _read(spark, lakehouse, "gold", gold.GOLD_TABLE).collect()
    return {(r.client_id, r.event_type, r.event_date): r for r in rows}


def test_metrics_per_grain(spark, tmp_path: Path) -> None:
    _silver(spark, tmp_path, EVENTS)
    assert gold.run(spark, BATCH_DATE, str(tmp_path), "run-1") == {"rows": 7, "events": 14}
    mart = _mart(spark, tmp_path)

    api = mart[("CLI_0001", "api_call", DAY1)]
    assert (api.event_count, api.avg_api_latency_ms, api.latency_sample_count) == (3, 200.0, 2)
    assert (api.p95_api_latency_ms, api.rate_limited_count) == (pytest.approx(290.0), 1)
    assert mart[("CLI_0001", "api_call", DAY2)].avg_api_latency_ms == 50.0

    tickets = mart[("CLI_0001", "support_ticket", DAY1)]
    assert (tickets.event_count, tickets.critical_ticket_count) == (2, 1)
    assert (tickets.avg_api_latency_ms, tickets.p95_api_latency_ms) == (None, None)

    renewals = mart[("CLI_0001", "contract_renewal", DAY1)]
    assert (renewals.event_count, renewals.pipeline_arr_delta_eur) == (5, 11.0)
    assert mart[("CLI_0001", "contract_renewal", DAY2)].pipeline_arr_delta_eur == 1200.0
    assert mart[("CLI_0002", "contract_renewal", DAY1)].pipeline_arr_delta_eur == 70.0

    view = mart[("CLI_0002", "page_view", DAY1)]
    assert (view.critical_ticket_count, view.pipeline_arr_delta_eur) == (0, 0.0)


def test_rerun_gives_the_same_table_and_audits(spark, tmp_path: Path) -> None:
    _silver(spark, tmp_path, EVENTS)
    gold.run(spark, BATCH_DATE, str(tmp_path), "run-1")
    first = _mart(spark, tmp_path)
    gold.run(spark, BATCH_DATE, str(tmp_path), "run-2")
    assert _mart(spark, tmp_path) == first

    audit = _read(spark, tmp_path, "dq", "dq_audit_results").filter("run_id = 'run-2'").collect()
    assert {r.table_name for r in audit} == {gold.GOLD_TABLE}
    assert {r.status for r in audit} == {"PASS"}
    assert {"row_count", "input_not_empty", "unique_grain", "event_reconciliation"} <= {
        r.check_name for r in audit
    }


@pytest.mark.parametrize(
    ("bad_rows", "check_name"),
    [([], "input_not_empty"), ([event("api_call", client=None)], "not_null_client_id")],
)
def test_failed_gate_keeps_the_published_table(
    spark, tmp_path: Path, bad_rows: list[tuple], check_name: str
) -> None:
    _silver(spark, tmp_path, EVENTS)
    gold.run(spark, BATCH_DATE, str(tmp_path), "run-1")
    before = _mart(spark, tmp_path)

    _silver(spark, tmp_path, bad_rows)
    with pytest.raises(DQGateFailedError, match=check_name):
        gold.run(spark, BATCH_DATE, str(tmp_path), "run-2")
    assert _mart(spark, tmp_path) == before
