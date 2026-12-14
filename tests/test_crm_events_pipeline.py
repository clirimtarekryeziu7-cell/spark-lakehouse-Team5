"""Unit tests for `crm_events` Bronze -> Silver: quarantine, enrichment, audit, idempotency."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql.types import StringType, StructField, StructType

from dq.framework import DQGateFailedError
from spark_jobs.bronze import ingest_crm_surveys
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver import transform_crm_events
from spark_jobs.silver.transform_clients import transform_clients

BATCH_DATE = "2026-01-01"
API_PAYLOAD = {"endpoint": "/v1/metrics", "status_code": 200, "latency_ms": 123, "region": "eu"}
TICKET_PAYLOAD = {"ticket_id": "T-1", "severity": "critical", "module": "auth", "sla_hours": 4}


def _event(event_id: str, **overrides) -> str:
    event = {
        "event_id": event_id,
        "client_id": "VIP_CORP_001",
        "event_type": "api_call",
        "timestamp": f"{BATCH_DATE}T00:01:00Z",
        "payload": API_PAYLOAD,
    }
    event.update(overrides)
    return json.dumps(event)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def test_silver_crm_events_quarantine_enrichment_audit_and_idempotency(
    spark, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    landing = tmp_path / "landing"
    lakehouse = tmp_path / "lakehouse"
    _write(
        landing / "clients" / "clients.csv",
        "client_id,client_name,tier\nVIP_CORP_001,VIP Global Corp,Enterprise\n",
    )
    lines = [
        _event("EVT-GOOD-1"),
        _event("EVT-GOOD-2", event_type="support_ticket", payload=TICKET_PAYLOAD),
        _event("EVT-ORPHAN", client_id="CLI_UNKNOWN"),
        _event("EVT-NO-CLIENT", client_id=None),
        _event("EVT-BAD-TYPE", event_type="dance_party"),
        _event("EVT-BAD-TIME", timestamp="not-a-date"),
        _event("EVT-BAD-PAYLOAD", payload="not-json"),
        _event("EVT-GOOD-1", timestamp=f"{BATCH_DATE}T09:00:00Z"),  # later copy of GOOD-1
        _event("EVT-TEXT-INT", payload={**API_PAYLOAD, "latency_ms": "12ms"}),
        _event("EVT-DECIMAL-INT", payload={**API_PAYLOAD, "latency_ms": 12.7}),
        _event(
            "EVT-NO-ENDPOINT", payload={k: v for k, v in API_PAYLOAD.items() if k != "endpoint"}
        ),
        # The earlier copy has an unknown client, so the later valid copy must be kept.
        _event("EVT-MIXED", client_id="CLI_UNKNOWN"),
        _event("EVT-MIXED", timestamp=f"{BATCH_DATE}T00:05:00Z"),
        # Same instant spelled two ways: the tie must always resolve to the same copy.
        _event("EVT-TIE", timestamp=f"{BATCH_DATE}T00:02:00Z"),
        _event("EVT-TIE", timestamp=f"{BATCH_DATE}T00:02:00+00:00"),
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
    assert set(silver) == {
        "EVT-GOOD-1",
        "EVT-GOOD-2",
        "EVT-TEXT-INT",
        "EVT-DECIMAL-INT",
        "EVT-NO-ENDPOINT",
        "EVT-MIXED",
        "EVT-TIE",
    }

    # Payload attributes are parsed and the client dimension is joined.
    assert silver["EVT-GOOD-1"]["latency_ms"] == 123
    assert silver["EVT-GOOD-1"]["client_name"] == "VIP Global Corp"
    assert silver["EVT-GOOD-2"]["severity"] == "critical"

    # A badly typed number becomes NULL without losing its neighbours or the raw value.
    assert silver["EVT-TEXT-INT"]["latency_ms"] is None
    assert silver["EVT-TEXT-INT"]["status_code"] == 200
    assert "12ms" in silver["EVT-TEXT-INT"]["payload_raw"]
    assert silver["EVT-DECIMAL-INT"]["latency_ms"] is None
    assert silver["EVT-NO-ENDPOINT"]["endpoint"] is None
    assert silver["EVT-TIE"]["timestamp_raw"].endswith("+00:00")

    # Events of unknown clients are quarantined, as projects of unknown clients are.
    orphan = next(row for row in quarantine if row["event_id"] == "EVT-ORPHAN")
    assert orphan["dq_reasons"] == ["unknown_client_id"]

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
    assert len(audit) == 10
    assert audit["expected_schema"]["status"] == "PASS"
    assert {row["run_id"] for row in audit.values()} == {"test-run-2"}
    assert audit["not_null_client_name"]["status"] == "PASS"
    assert audit["unknown_client_id"]["status"] == "WARN"
    assert audit["unknown_client_id"]["failed_count"] == 2
    assert audit["payload_field_types"]["status"] == "WARN"
    assert audit["payload_field_types"]["failed_count"] == 2
    assert audit["payload_required_fields"]["status"] == "WARN"
    assert audit["payload_required_fields"]["failed_count"] == 1
    assert audit["not_null_event_id"]["status"] == "PASS"
    assert audit["unique_event_id"]["status"] == "PASS"
    assert audit["row_reconciliation"]["status"] == "PASS"
    assert audit["quarantine_ratio"]["status"] == "WARN"

    # A failed schema check stops the job and leaves the published partition as it was.
    silver_path = join_path(str(lakehouse), "silver", "silver_crm_events")
    silver_table = DeltaTable.forPath(spark, silver_path)
    before = silver_table.history(1).first()["version"]
    wrong = StructType([StructField("event_id", StringType())])
    monkeypatch.setattr(transform_crm_events, "SILVER_CRM_EVENTS_SCHEMA", wrong)
    with pytest.raises(DQGateFailedError, match="expected_schema"):
        transform_crm_events.run(spark, BATCH_DATE, str(lakehouse), "test-run-3")
    assert silver_table.history(1).first()["version"] == before  # nothing was written at all
