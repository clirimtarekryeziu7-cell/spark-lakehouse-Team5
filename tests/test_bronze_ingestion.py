"""Unit tests for Bronze ingestion jobs, shared I/O helpers, and the Bronze DQ gate."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import Row

from dq.checks import check_non_empty_partition
from dq.framework import DQGateFailedError
from spark_jobs.bronze import (
    dq_bronze_gate,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.bronze.ingest_hr import TIMESHEETS_RAW_SCHEMA
from spark_jobs.common.spark_session import join_path

META_COLS = {"_batch_date", "_ingested_at", "_source_file"}
FRIDAY, SATURDAY = "2026-01-09", "2026-01-10"


# --------------------------------------------------------------------------- fixtures


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _partition(landing: Path, dataset: str, batch_date: str, filename: str) -> Path:
    return landing / dataset / f"date={batch_date}" / filename


def _write_reference(landing: Path) -> None:
    _write(landing / "clients" / "clients.csv", "client_id,client_name,tier\nCLI_0002,Acme,Gold\n")
    _write(
        landing / "projects" / "projects.csv",
        "project_id,client_id,budget_eur,status\nPRJ_0001,CLI_0002,12200.0,Active\n",
    )
    questions = [
        {"question_id": "Q01", "dimension": "enps", "scale_min": 0, "scale_max": 10,
         "prompt_text": "Recommend?"},
        {"question_id": "Q02", "dimension": "work_life_balance", "scale_min": 1, "scale_max": 5,
         "prompt_text": "Balance?"},
    ]  # fmt: skip
    _write(landing / "survey_questions" / "survey_questions.json", json.dumps(questions, indent=2))


def _write_daily(spark, landing: Path, batch_date: str, *, n_events: int = 2) -> None:
    """Write one day of every daily dataset (fx_rates and surveys only on Fridays here)."""
    _write(
        _partition(landing, "employees", batch_date, "part-000.csv"),
        "emp_id,full_name,department,role,seniority_level,hourly_rate_eur,hire_date,"
        "last_promotion_date,work_mode,distance_km,manager_id,is_active,termination_date,"
        "churn_type,snapshot_date\n"
        f"EMP_0001,Ann Lee,Sales,CSM,Senior,63.69,2023-01-31,2023-11-09,Hybrid,12.6,EMP_0259,"
        f"true,,,{batch_date}\n",
    )
    # Spark names its output part-00000-<uuid>.parquet; rename to the landing convention.
    tmp_dir = landing / "_tmp_timesheets" / batch_date
    spark.createDataFrame(
        [Row("TS-1", "EMP_0001", "PRJ_0001", date.fromisoformat(batch_date), 5.5)],
        schema=TIMESHEETS_RAW_SCHEMA,
    ).coalesce(1).write.mode("overwrite").parquet(str(tmp_dir))
    target = _partition(landing, "timesheets", batch_date, "part-000.parquet")
    target.parent.mkdir(parents=True, exist_ok=True)
    next(tmp_dir.glob("part-*.parquet")).replace(target)
    _write(
        _partition(landing, "invoices", batch_date, "part-000.jsonl"),
        "\n".join(
            [
                json.dumps({"inv_id": "INV-1", "client_id": "CLI_0002", "project_id": "PRJ_0001",
                            "amount": 6401.6, "currency": "EUR", "issued_at": "2026-01-09",
                            "paid_at": None}),
                json.dumps({"inv_id": "INV-2", "client_id": "CLI_0002", "project_id": "PRJ_0001",
                            "amount": -120.5, "currency": "USD", "issued_at": "09.01.2026",
                            "paid_at": "12.01.2026"}),
            ]
        ),
    )  # fmt: skip
    _write(
        _partition(landing, "expenses", batch_date, "part-000.csv"),
        "exp_id,department,category,amount,currency,expense_date\n"
        f"EXP-1,Sales,Training,110.19,EUR,{batch_date}\n",
    )
    events = [
        {"event_id": f"EVT-{i}", "client_id": "VIP_CORP_001", "event_type": "api_call",
         "timestamp": f"{batch_date}T00:01:00Z",
         "payload": {"endpoint": "/v1/metrics", "status_code": 200, "latency_ms": 123}}
        for i in range(n_events)
    ]  # fmt: skip
    _write(
        _partition(landing, "crm_events", batch_date, "part-000.jsonl"),
        "\n".join(json.dumps(e) for e in events),
    )
    if date.fromisoformat(batch_date).weekday() < 5:
        _write(
            _partition(landing, "fx_rates", batch_date, "part-000.json"),
            json.dumps(
                [{"rate_date": batch_date, "currency_from": "EUR", "currency_to": "USD",
                  "rate": 1.086119}],
                indent=2,
            ),
        )  # fmt: skip
        survey = {
            "survey_id": "SRV-1", "emp_id": "EMP_0001", "submitted_at": f"{batch_date}T08:00:31Z",
            "enps_score": 11, "overall_comment": "ok",
            "answers": [{"question_id": "Q01", "dimension": "enps", "numeric_score": 11,
                         "written_answer": None}],
        }  # fmt: skip
        _write(_partition(landing, "employee_surveys", batch_date, "part-000.jsonl"),
               json.dumps(survey))  # fmt: skip


def _ingest_all(spark, batch_date: str, landing: Path, lakehouse: Path) -> dict[str, int]:
    args = (spark, batch_date, str(landing), str(lakehouse))
    ingest_clients(*args)
    counts: dict[str, int] = {}
    for job in (ingest_reference, ingest_hr, ingest_finance, ingest_crm_surveys):
        counts.update(job.run(*args))
    return counts


def _bronze(spark, lakehouse: Path, table: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), "bronze", table))


@pytest.fixture()
def roots(spark, tmp_path: Path) -> tuple[Path, Path]:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _write_reference(landing)
    _write_daily(spark, landing, FRIDAY)
    _write_daily(spark, landing, SATURDAY)
    return landing, lakehouse


# --------------------------------------------------------------------------- tests


ALL_TABLES = (
    "clients", "projects", "survey_questions", "employees", "timesheets",
    "fx_rates", "invoices", "expenses", "crm_events", "employee_surveys",
)  # fmt: skip


def test_all_tables_get_metadata_and_counts(spark, roots) -> None:
    landing, lakehouse = roots
    counts = _ingest_all(spark, FRIDAY, landing, lakehouse)

    assert counts == {
        "projects": 1, "survey_questions": 2, "employees": 1, "timesheets": 1, "fx_rates": 1,
        "invoices": 2, "expenses": 1, "crm_events": 2, "employee_surveys": 1,
    }  # fmt: skip
    for table in ALL_TABLES:
        df = _bronze(spark, lakehouse, table)
        assert META_COLS.issubset(df.columns), table
        assert df.filter(
            "_batch_date IS NULL OR _ingested_at IS NULL OR _source_file IS NULL"
        ).isEmpty(), table


def test_rerun_same_date_is_idempotent_and_other_dates_untouched(spark, roots) -> None:
    landing, lakehouse = roots
    _ingest_all(spark, FRIDAY, landing, lakehouse)
    _ingest_all(spark, SATURDAY, landing, lakehouse)
    before = {t: _bronze(spark, lakehouse, t).count() for t in ALL_TABLES}

    _ingest_all(spark, FRIDAY, landing, lakehouse)
    after = {t: _bronze(spark, lakehouse, t).count() for t in ALL_TABLES}
    assert after == before

    crm = _bronze(spark, lakehouse, "crm_events")
    assert {r["_batch_date"] for r in crm.select("_batch_date").distinct().collect()} == {
        date(2026, 1, 9),
        date(2026, 1, 10),
    }


def test_rerun_replaces_partition_when_landing_changes(spark, roots) -> None:
    landing, lakehouse = roots
    _ingest_all(spark, FRIDAY, landing, lakehouse)
    _write_daily(spark, landing, FRIDAY, n_events=5)
    _ingest_all(spark, FRIDAY, landing, lakehouse)
    assert _bronze(spark, lakehouse, "crm_events").count() == 5


def test_weekend_fx_and_non_wave_surveys_are_skipped(spark, roots) -> None:
    landing, lakehouse = roots
    counts = _ingest_all(spark, SATURDAY, landing, lakehouse)
    assert counts["fx_rates"] == 0
    assert counts["employee_surveys"] == 0
    assert counts["crm_events"] == 2


def test_missing_required_file_raises(spark, roots) -> None:
    landing, lakehouse = roots
    _partition(landing, "invoices", FRIDAY, "part-000.jsonl").unlink()
    with pytest.raises(FileNotFoundError, match="invoices"):
        ingest_finance.run(spark, FRIDAY, str(landing), str(lakehouse))


def test_raw_values_are_preserved(spark, roots) -> None:
    landing, lakehouse = roots
    _ingest_all(spark, FRIDAY, landing, lakehouse)

    inv = {r["inv_id"]: r for r in _bronze(spark, lakehouse, "invoices").collect()}
    assert inv["INV-2"]["issued_at"] == "09.01.2026"  # EU date kept as raw string
    assert inv["INV-2"]["amount"] == "-120.5"  # credit note kept
    assert inv["INV-1"]["paid_at"] is None

    evt = _bronze(spark, lakehouse, "crm_events").first()
    assert json.loads(evt["payload"]) == {
        "endpoint": "/v1/metrics",
        "status_code": 200,
        "latency_ms": 123,
    }

    srv = _bronze(spark, lakehouse, "employee_surveys").first()
    assert srv["enps_score"] == "11"  # out-of-range score kept for Silver to quarantine
    assert json.loads(srv["answers"])[0]["numeric_score"] == 11

    ts = _bronze(spark, lakehouse, "timesheets")
    assert dict(ts.dtypes)["work_date"] == "date"  # Parquet native types kept


def test_bronze_dq_gate_passes_weekend_and_fails_missing(spark, roots) -> None:
    landing, lakehouse = roots
    _ingest_all(spark, SATURDAY, landing, lakehouse)
    results = dq_bronze_gate.run(spark, SATURDAY, str(lakehouse), run_id="t1")
    fx = [
        r for r in results if r.table_name == "fx_rates" and r.check_name == "non_empty_partition"
    ]
    assert fx[0].status == "PASS"

    # A weekday with no Bronze rows for a mandatory table must fail the gate.
    with pytest.raises(DQGateFailedError):
        dq_bronze_gate.run(spark, "2026-01-12", str(lakehouse), run_id="t2")

    audit = spark.read.format("delta").load(join_path(str(lakehouse), "dq", "dq_audit_results"))
    assert audit.filter("layer = 'bronze' AND check_name = 'row_count'").count() > 0


def test_check_non_empty_partition_weekend_rule(spark) -> None:
    empty = spark.range(0)

    def status(batch_date: str, **kwargs) -> str:
        return check_non_empty_partition(
            empty,
            run_id="r",
            batch_date=batch_date,
            layer="bronze",
            table_name="fx_rates",
            **kwargs,
        ).status

    assert status(SATURDAY, allow_weekends_empty=True) == "PASS"
    assert status(FRIDAY, allow_weekends_empty=True) == "FAIL"
    assert status(FRIDAY, severity="WARN") == "WARN"


def test_malformed_json_and_csv_rows_are_kept(spark, roots) -> None:
    landing, lakehouse = roots
    crm_file = _partition(landing, "crm_events", FRIDAY, "part-000.jsonl")
    crm_file.write_text(
        crm_file.read_text(encoding="utf-8") + '\n{"event_id": "EVT-BAD", ', "utf-8"
    )
    exp_file = _partition(landing, "expenses", FRIDAY, "part-000.csv")
    exp_file.write_text(
        exp_file.read_text(encoding="utf-8") + "EXP-BAD,Sales,Training,1.0,EUR,2026-01-09,EXTRA\n",
        "utf-8",
    )

    counts = _ingest_all(spark, FRIDAY, landing, lakehouse)
    assert counts["crm_events"] == 3  # 2 good + 1 malformed, nothing dropped
    assert counts["expenses"] == 2

    crm_bad = _bronze(spark, lakehouse, "crm_events").filter("_corrupt_record IS NOT NULL")
    assert crm_bad.count() == 1
    assert "EVT-BAD" in crm_bad.first()["_corrupt_record"]

    exp_bad = _bronze(spark, lakehouse, "expenses").filter("_corrupt_record IS NOT NULL")
    assert exp_bad.count() == 1
    assert exp_bad.first()["_corrupt_record"].endswith("EXTRA")


def test_invalid_batch_date_is_rejected(spark, roots) -> None:
    landing, lakehouse = roots
    with pytest.raises(ValueError):
        ingest_hr.run(spark, "2026-01-09' OR '1'='1", str(landing), str(lakehouse))


def test_vanished_optional_file_keeps_existing_bronze_partition(spark, roots, caplog) -> None:
    landing, lakehouse = roots
    _ingest_all(spark, FRIDAY, landing, lakehouse)
    _partition(landing, "fx_rates", FRIDAY, "part-000.json").unlink()
    _partition(landing, "employee_surveys", FRIDAY, "part-000.jsonl").unlink()

    with caplog.at_level("WARNING", logger="spark_jobs.common.io"):
        counts = _ingest_all(spark, FRIDAY, landing, lakehouse)

    assert counts["fx_rates"] == 1  # raw history kept, not erased
    assert counts["employee_surveys"] == 1
    assert _bronze(spark, lakehouse, "fx_rates").count() == 1
    assert "keeping them" in caplog.text


def _io_warnings(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "spark_jobs.common.io" and r.levelname == "WARNING"
    ]


def test_weekday_fx_gap_warns_and_gate_fails(spark, roots, caplog) -> None:
    landing, lakehouse = roots
    _partition(landing, "fx_rates", FRIDAY, "part-000.json").unlink()

    with caplog.at_level("INFO", logger="spark_jobs.common.io"):
        counts = _ingest_all(spark, FRIDAY, landing, lakehouse)

    assert counts["fx_rates"] == 0  # ingest continues
    assert any("weekday" in m for m in _io_warnings(caplog))
    with pytest.raises(DQGateFailedError, match="fx_rates"):
        dq_bronze_gate.run(spark, FRIDAY, str(lakehouse), run_id="t-weekday")


def test_weekend_skip_logs_no_warning(spark, roots, caplog) -> None:
    landing, lakehouse = roots
    with caplog.at_level("INFO", logger="spark_jobs.common.io"):
        _ingest_all(spark, SATURDAY, landing, lakehouse)
    assert _io_warnings(caplog) == []


def test_corrupt_records_check_warns_without_failing_gate(spark, roots) -> None:
    landing, lakehouse = roots
    crm_file = _partition(landing, "crm_events", FRIDAY, "part-000.jsonl")
    crm_file.write_text(
        crm_file.read_text(encoding="utf-8") + '\n{"event_id": "EVT-BAD", ', "utf-8"
    )
    _ingest_all(spark, FRIDAY, landing, lakehouse)

    results = dq_bronze_gate.run(spark, FRIDAY, str(lakehouse), run_id="t-corrupt")  # no raise
    corrupt = {r.table_name: r for r in results if r.check_name == "corrupt_records"}

    assert corrupt["crm_events"].status == "WARN"
    assert (corrupt["crm_events"].failed_count, corrupt["crm_events"].total_count) == (1, 3)
    assert corrupt["invoices"].status == "PASS"
    assert "timesheets" not in corrupt and "clients" not in corrupt  # no _corrupt_record column
