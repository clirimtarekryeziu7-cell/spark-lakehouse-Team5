"""Unit test for `projects` Bronze -> Silver: typing, quarantine, dedup, audit, idempotency."""

from __future__ import annotations

from pathlib import Path

from spark_jobs.bronze import ingest_reference
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver import transform_projects
from spark_jobs.silver.transform_clients import transform_clients

BATCH_DATE = "2026-01-01"


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def test_silver_projects_quarantine_dedup_audit_and_idempotency(spark, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    lakehouse = tmp_path / "lakehouse"
    _write(
        landing / "clients" / "clients.csv",
        "client_id,client_name,tier\nCLI_0002,Acme,Gold\n",
    )
    rows = [
        "PRJ_0001,CLI_0002,12200.0,Active",
        "PRJ_0001,CLI_0002,12200.0,Active",
        "PRJ_0002,CLI_9999,5000.0,Active",
        "PRJ_0003,CLI_0002,-1,Active",
        "PRJ_0004,CLI_0002,5000.0,Cancelled",
        ",CLI_0002,5000.0,Planned",
    ]
    _write(
        landing / "projects" / "projects.csv",
        "\n".join(["project_id,client_id,budget_eur,status", *rows]) + "\n",
    )
    _write(landing / "survey_questions" / "survey_questions.json", "[]")

    ingest_clients(
        spark, batch_date=BATCH_DATE, landing_root=str(landing), lakehouse_root=str(lakehouse)
    )
    ingest_reference.run(spark, BATCH_DATE, str(landing), str(lakehouse))
    transform_clients(spark, batch_date=BATCH_DATE, lakehouse_root=str(lakehouse))
    transform_projects.run(spark, BATCH_DATE, str(lakehouse), "test-run-1")
    counts = transform_projects.run(spark, BATCH_DATE, str(lakehouse), "test-run-2")

    def read(*parts: str):
        return spark.read.format("delta").load(join_path(str(lakehouse), *parts))

    silver = read("silver", "silver_projects").collect()
    quarantine = read("silver_quarantine", "projects").collect()

    assert counts == {"read": 6, "valid": 1, "quarantined": 5}
    assert [(r["project_id"], r["budget_eur"]) for r in silver] == [("PRJ_0001", 12200.0)]
    assert len(quarantine) == 5
    assert sorted(reason for r in quarantine for reason in r["dq_reasons"]) == [
        "duplicate_project_id",
        "invalid_budget",
        "invalid_status",
        "missing_project_id",
        "unknown_client_id",
    ]
    audit = read("dq", "dq_audit_results").filter("table_name = 'silver_projects'").collect()
    assert len(audit) == 5
    assert {r["status"] for r in audit if r["check_name"] == "expected_schema"} == {"PASS"}
    assert {r["run_id"] for r in audit} == {"test-run-2"}
