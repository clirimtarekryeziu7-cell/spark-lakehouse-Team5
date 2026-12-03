"""Unit tests for `crm_events` Bronze -> Silver: quarantine, enrichment, audit, idempotency."""

from __future__ import annotations

import json
from pathlib import Path

from spark_jobs.bronze import ingest_crm_surveys
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver import transform_crm_events
from spark_jobs.silver.transform_clients import transform_clients

BATCH_DATE = "2026-01-01"


def _event(event_id: str, **overrides) -> str:
    event = {
        "event_id": event_id,
        "client_id": "VIP_CORP_001",
        "event_type": "api_call",
        "timestamp": f"{BATCH_DATE}T00:01:00Z",
        "payload": {"endpoint": "/v1/metrics", "status_code": 200, "latency_ms": 123},
    }
    event.update(overrides)
    return json.dumps(event)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def test_silver_crm_events_quarantine_enrichment_audit_and_idempotency(
    spark, tmp_path: Path
) -> None:
    landing = tmp_path / "landing"
    lakehouse = tmp_path / "lakehouse"
    _write(
        landing / "clients" / "clients.csv",
        "client_id,client_name,tier\nVIP_CORP_001,VIP Global Corp,Enterprise\n",
    )
    lines = [
        _event("EVT-GOOD-1"),
        _event("EVT-GOOD-2", event_type="support_ticket", payload={"severity": "critical"}),
        _event("EVT-ORPHAN", client_id="CLI_UNKNOWN"),
        _event("EVT-NO-CLIENT", client_id=None),
        _event("EVT-BAD-TYPE", event_type="dance_party"),
        _event("EVT-BAD-TIME", timestamp="not-a-date"),
        _event("EVT-BAD-PAYLOAD", payload="not-json"),
        _event("EVT-GOOD-1", timestamp=f"{BATCH_DATE}T09:00:00Z"),  # later copy of GOOD-1
        '{"event_id": "EVT-BROKEN", ',
    ]
    _write(landing / "crm_events" / f"date={BATCH_DATE}" / "part-000.jsonl", "\n".join(lines))

    ingest_clients(
        spark, batch_date=BATCH_DATE, landing_root=str(landing), lakehouse_root=str(lakehouse)
    )
    ingest_crm_surveys.run(spark, BATCH_DATE, str(landing), str(lakehouse))
    transform_clients(spark, batch_date=BATCH_DATE, lakehouse_root=str(lakehouse))

    # Run Silver twice for the same date: nothing may be duplicated.
    transform_crm_events.run(spark, BATCH_DATE, str(lakehouse), "test-run-1")
    transform_crm_events.run(spark, BATCH_DATE, str(lakehouse), "test-run-2")

    def read(*parts: str):
        return spark.read.format("delta").load(join_path(str(lakehouse), *parts))

    silver = {row["event_id"]: row for row in read("silver", "silver_crm_events").collect()}
    quarantine = read("silver_quarantine", "crm_events").collect()

    # Zero silent data loss: every input line ends up in exactly one of the two tables.
    assert len(silver) + len(quarantine) == len(lines)
    assert set(silver) == {"EVT-GOOD-1", "EVT-GOOD-2", "EVT-ORPHAN"}

    # Payload attributes are parsed and the client dimension is joined.
    assert silver["EVT-GOOD-1"]["latency_ms"] == 123
    assert silver["EVT-GOOD-1"]["client_name"] == "VIP Global Corp"
    assert silver["EVT-GOOD-2"]["severity"] == "critical"
    assert silver["EVT-ORPHAN"]["client_name"] is None

    reasons = {reason for row in quarantine for reason in row["dq_reasons"]}
    assert {
        "malformed_record",
        "missing_client_id",
        "invalid_event_type",
        "invalid_timestamp",
        "invalid_payload",
        "duplicate_event_id",
    } <= reasons
    # The raw value that failed parsing is still there to investigate.
    assert "not-a-date" in {row["timestamp_raw"] for row in quarantine}
    # Dedup keeps the earliest copy.
    assert silver["EVT-GOOD-1"]["event_ts"].minute == 1

    audit = {
        row["check_name"]: row
        for row in read("dq", "dq_audit_results")
        .filter("table_name = 'silver_crm_events'")
        .collect()
    }
    assert len(audit) == 6
    assert {row["run_id"] for row in audit.values()} == {"test-run-2"}
    assert audit["not_null_client_name"]["status"] == "WARN"
    assert audit["not_null_client_name"]["failed_count"] == 1
    assert audit["not_null_event_id"]["status"] == "PASS"
    assert audit["unique_event_id"]["status"] == "PASS"
    assert audit["row_reconciliation"]["status"] == "PASS"
    assert audit["quarantine_ratio"]["status"] == "WARN"
