"""Tests for `silver_employees_scd2` and the SCD2 / shared DQ checks."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from dq.checks import (
    check_expected_schema,
    check_quarantine_ratio,
    check_scd2_no_overlaps,
    check_scd2_single_current,
    check_unique_key,
)
from spark_jobs.bronze.ingest_hr import EMPLOYEES_RAW_SCHEMA
from spark_jobs.common.io import add_bronze_metadata, replace_partition
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_employees_scd2 import (
    SILVER_EMPLOYEES_SCD2_SCHEMA,
    run,
)

OPEN_END = date(9999, 12, 31)
D1, D2, D3, D4 = "2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"
DQ = dict(run_id="t", batch_date=D1, layer="silver", table_name="t")


def emp(emp_id: str, snapshot: str, **overrides) -> dict:
    row = dict(
        emp_id=emp_id,
        full_name=f"Name {emp_id}",
        department="Data",
        role="Data Engineer",
        seniority_level="Mid",
        hourly_rate_eur="50.00",
        hire_date="2023-01-01",
        last_promotion_date="2024-01-01",
        work_mode="Hybrid",
        distance_km="10.5",
        manager_id="EMP_0100",
        is_active="true",
        termination_date=None,
        churn_type=None,
        snapshot_date=snapshot,
        _corrupt_record=None,
    )
    row.update(overrides)
    return row


def load_bronze(spark, lakehouse: Path, batch_date: str, rows: list[dict]) -> None:
    names = [f.name for f in EMPLOYEES_RAW_SCHEMA.fields]
    df = spark.createDataFrame([tuple(r[n] for n in names) for r in rows], EMPLOYEES_RAW_SCHEMA)
    replace_partition(
        spark,
        add_bronze_metadata(df, batch_date),
        join_path(str(lakehouse), "bronze", "employees"),
        batch_date,
    )


def history(spark, lakehouse: Path):
    return spark.read.format("delta").load(
        join_path(str(lakehouse), "silver", "silver_employees_scd2")
    )


def versions(spark, lakehouse: Path, emp_id: str) -> list:
    return (
        history(spark, lakehouse)
        .filter(F.col("emp_id") == emp_id)
        .orderBy("valid_from")
        .select(
            "valid_from", "valid_to", "is_current", "department", "hourly_rate_eur", "is_active"
        )
        .collect()
    )


@pytest.fixture
def four_days(spark, tmp_path: Path) -> Path:
    """4 snapshots covering the interesting cases.

    E1 unchanged; E2 rate change on D3; E3 dept A->B->A; E4 leaves on D3;
    E5 untracked work_mode change on D2; E6 has an invalid department on D2;
    E7 appears twice on D2 (copies differ only in untracked `work_mode`);
    D3 also holds one malformed source line.
    """
    lakehouse = tmp_path / "lakehouse"
    malformed = {k: None for k in emp("x", D3)} | {"_corrupt_record": "EMP_9,broken,,"}
    days = {
        D1: [emp(f"E{i}", D1) for i in range(1, 8)],
        D2: [
            emp("E1", D2),
            emp("E2", D2),
            emp("E3", D2, department="Sales"),
            emp("E4", D2),
            emp("E5", D2, work_mode="Remote"),
            emp("E6", D2, department="Marketing"),
            emp("E7", D2, work_mode="Onsite"),
            emp("E7", D2, work_mode="Hybrid"),
        ],
        D3: [
            emp("E1", D3),
            emp("E2", D3, hourly_rate_eur="55.00"),
            emp("E3", D3),
            emp("E4", D3, is_active="false", termination_date=D3, churn_type="voluntary"),
            emp("E5", D3, work_mode="Remote"),
            emp("E6", D3),
            emp("E7", D3),
            malformed,
        ],
        D4: [
            emp("E1", D4),
            emp("E2", D4, hourly_rate_eur="55.00"),
            emp("E3", D4),
            emp("E4", D4, is_active="false", termination_date=D3, churn_type="voluntary"),
            emp("E5", D4, work_mode="Remote"),
            emp("E6", D4),
            emp("E7", D4),
        ],
    }
    for batch_date, rows in days.items():
        load_bronze(spark, lakehouse, batch_date, rows)
        run(spark, batch_date, lakehouse_root=str(lakehouse), run_id=f"run-{batch_date}")
    return lakehouse


def test_scd2_versions_and_closed_intervals(spark, four_days: Path) -> None:
    d = date.fromisoformat
    e1 = versions(spark, four_days, "E1")
    assert [(r.valid_from, r.valid_to, r.is_current) for r in e1] == [(d(D1), OPEN_END, True)]

    e2 = versions(spark, four_days, "E2")
    assert [(r.valid_from, r.valid_to, r.hourly_rate_eur) for r in e2] == [
        (d(D1), d(D2), 50.0),
        (d(D3), OPEN_END, 55.0),
    ]

    e3 = versions(spark, four_days, "E3")  # A -> B -> A gives 3 versions
    assert [(r.valid_from, r.valid_to, r.department) for r in e3] == [
        (d(D1), d(D1), "Data"),
        (d(D2), d(D2), "Sales"),
        (d(D3), OPEN_END, "Data"),
    ]

    e4 = versions(spark, four_days, "E4")
    assert [(r.valid_from, r.is_active, r.is_current) for r in e4] == [
        (d(D1), True, False),
        (d(D3), False, True),
    ]
    leaver = history(spark, four_days).filter("emp_id = 'E4' AND is_current").first()
    assert leaver.termination_date == d(D3) and leaver.churn_type == "voluntary"

    # Untracked attribute change does not open a new version.
    assert len(versions(spark, four_days, "E5")) == 1


def test_invalid_snapshot_is_quarantined_not_versioned(spark, four_days: Path) -> None:
    quarantine = spark.read.format("delta").load(
        join_path(str(four_days), "silver_quarantine", "employees")
    )
    rows = {(r.emp_id, r._batch_date.isoformat()): r for r in quarantine.collect()}
    assert set(rows) == {("E6", D2), ("E7", D2), (None, D3)}

    bad_dept = rows[("E6", D2)]
    assert bad_dept.dq_reasons == ["invalid_department"]
    assert bad_dept.department == "Marketing"  # bad value kept for investigation

    # Extra copy is quarantined, not silently dropped.
    assert rows[("E7", D2)].dq_reasons == ["duplicate_snapshot"]

    malformed = rows[(None, D3)]
    assert "malformed_record" in malformed.dq_reasons
    assert malformed._corrupt_record == "EMP_9,broken,,"

    # D2 snapshot skipped -> E6's first version simply stays open.
    e6 = versions(spark, four_days, "E6")
    assert [(r.valid_from, r.valid_to) for r in e6] == [(date.fromisoformat(D1), OPEN_END)]


def test_duplicate_pick_is_independent_of_row_order(spark, tmp_path: Path) -> None:
    kept = []
    for order in ("Onsite-first", "Hybrid-first"):
        lakehouse = tmp_path / order
        copies = [emp("E7", D1, work_mode="Onsite"), emp("E7", D1, work_mode="Hybrid")]
        if order == "Hybrid-first":
            copies.reverse()
        load_bronze(spark, lakehouse, D1, copies)
        run(spark, D1, lakehouse_root=str(lakehouse), run_id=order)
        kept.append(history(spark, lakehouse).first().work_mode)
    assert kept[0] == kept[1]


def test_failed_gate_keeps_published_history(spark, four_days: Path, monkeypatch) -> None:
    from dataclasses import replace

    import spark_jobs.silver.transform_employees_scd2 as job
    from dq.framework import DQGateFailedError

    before = history(spark, four_days).count()
    real_check = job.check_scd2_no_overlaps
    monkeypatch.setattr(
        job,
        "check_scd2_no_overlaps",
        lambda df, **kw: replace(real_check(df, **kw), status="FAIL", failed_count=1),
    )
    load_bronze(spark, four_days, "2026-01-05", [emp("E1", "2026-01-05", role="Lead Engineer")])
    with pytest.raises(DQGateFailedError):
        run(spark, "2026-01-05", lakehouse_root=str(four_days), run_id="gate-fail")
    assert history(spark, four_days).count() == before  # new E1 version not published


def test_lost_snapshot_row_fails_reconciliation(spark, four_days: Path, monkeypatch) -> None:
    import spark_jobs.silver.transform_employees_scd2 as job
    from dq.framework import DQGateFailedError

    before = history(spark, four_days).count()
    real_validate = job.validate_snapshots
    monkeypatch.setattr(
        job, "validate_snapshots", lambda df: real_validate(df).filter("emp_id <> 'E1'")
    )
    with pytest.raises(DQGateFailedError, match="row_reconciliation"):
        run(spark, D4, lakehouse_root=str(four_days), run_id="lost-rows")
    assert history(spark, four_days).count() == before  # E1's history is still published


def test_point_in_time_join_uses_rate_valid_on_work_date(spark, four_days: Path) -> None:
    ts = spark.createDataFrame(
        [("E2", date.fromisoformat(D2)), ("E2", date.fromisoformat(D4))],
        "emp_id string, work_date date",
    )
    emp_df = history(spark, four_days)
    joined = ts.join(
        emp_df,
        (ts.emp_id == emp_df.emp_id) & ts.work_date.between(emp_df.valid_from, emp_df.valid_to),
    )
    rates = sorted((r.work_date.isoformat(), r.hourly_rate_eur) for r in joined.collect())
    assert rates == [(D2, 50.0), (D4, 55.0)]


def test_rerun_any_date_gives_identical_history(spark, four_days: Path) -> None:
    cols = [c for c in history(spark, four_days).columns if c != "_silver_updated_at"]
    before = sorted(history(spark, four_days).select(*cols).collect())
    run(spark, D2, lakehouse_root=str(four_days), run_id="rerun-d2")  # out of order
    run(spark, D4, lakehouse_root=str(four_days), run_id="rerun-d4")
    after = sorted(history(spark, four_days).select(*cols).collect())
    assert before == after

    q = spark.read.format("delta").load(join_path(str(four_days), "silver_quarantine", "employees"))
    assert q.count() == 3  # rebuilt, not duplicated, by the re-runs


def test_output_schema_and_audit_rows(spark, four_days: Path) -> None:
    df = history(spark, four_days)
    actual = {f.name: f.dataType for f in df.schema.fields}
    assert actual == {f.name: f.dataType for f in SILVER_EMPLOYEES_SCD2_SCHEMA.fields}

    audit = (
        spark.read.format("delta")
        .load(join_path(str(four_days), "dq", "dq_audit_results"))
        .filter(F.col("batch_date") == F.lit(D2).cast("date"))
    )
    checks = {r.check_name: r for r in audit.collect()}
    assert set(checks) == {
        "row_reconciliation",
        "expected_schema",
        "not_null_emp_id",
        "unique_emp_id_valid_from",
        "scd2_no_overlaps",
        "scd2_single_current",
        "row_count",
        "quarantine_ratio",
        "untracked_attribute_changed",
    }
    assert {r.table_name for r in checks.values()} == {"silver_employees_scd2"}
    reconciled = checks["row_reconciliation"]
    assert (reconciled.failed_count, reconciled.total_count) == (0, 15)  # all Bronze: D1 + D2
    ratio = checks["quarantine_ratio"]
    assert (ratio.failed_count, ratio.total_count) == (2, 8)  # bad dept + duplicate copy
    assert ratio.status == "WARN"  # 25% > 8%
    assert checks["untracked_attribute_changed"].status == "WARN"  # E5's work_mode on D2
    soft = {"quarantine_ratio", "untracked_attribute_changed"}
    assert all(r.status == "PASS" for n, r in checks.items() if n not in soft)


def test_negative_distance_quarantined_and_untracked_change_warned(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    days = {
        D1: [emp("E1", D1), emp("E2", D1), emp("E3", D1, distance_km="-2.0")],
        # E1: untracked change only (lost by the history) -> counted.
        # E2: untracked change together with a tracked one (new version keeps it) -> not counted.
        D2: [
            emp("E1", D2, work_mode="Remote"),
            emp("E2", D2, work_mode="Remote", department="Sales"),
            emp("E3", D2),
        ],
    }
    for batch_date, rows in days.items():
        load_bronze(spark, lakehouse, batch_date, rows)
        run(spark, batch_date, lakehouse_root=str(lakehouse), run_id=f"run-{batch_date}")

    quarantine = spark.read.format("delta").load(
        join_path(str(lakehouse), "silver_quarantine", "employees")
    )
    assert [(r.emp_id, r.dq_reasons) for r in quarantine.collect()] == [
        ("E3", ["invalid_distance_km"])
    ]

    audit = (
        spark.read.format("delta")
        .load(join_path(str(lakehouse), "dq", "dq_audit_results"))
        .filter(F.col("check_name") == "untracked_attribute_changed")
    )
    by_day = {r.batch_date.isoformat(): r for r in audit.collect()}
    assert (by_day[D1].failed_count, by_day[D1].status) == (0, "PASS")
    assert (by_day[D2].failed_count, by_day[D2].total_count) == (1, 3)
    assert by_day[D2].status == "WARN"


def test_check_scd2_no_overlaps_and_single_current(spark) -> None:
    d = date.fromisoformat
    schema = "emp_id string, valid_from date, valid_to date, is_current boolean"
    good = spark.createDataFrame(
        [("A", d(D1), d(D2), False), ("A", d(D3), OPEN_END, True), ("B", d(D1), OPEN_END, True)],
        schema,
    )
    bad = spark.createDataFrame(
        [
            ("A", d(D1), d(D3), False),  # overlaps the next version
            ("A", d(D3), OPEN_END, True),
            ("B", d(D4), d(D2), True),  # valid_from > valid_to
            ("C", d(D1), OPEN_END, False),  # no current version
        ],
        schema,
    )
    assert check_scd2_no_overlaps(good, **DQ).status == "PASS"
    result = check_scd2_no_overlaps(bad, **DQ)
    assert (result.status, result.failed_count) == ("FAIL", 2)

    assert check_scd2_single_current(good, **DQ).status == "PASS"
    result = check_scd2_single_current(bad, **DQ)
    # B: is_current but valid_to is not the sentinel; C: no current version.
    assert (result.status, result.failed_count, result.total_count) == ("FAIL", 2, 3)


def test_check_unique_key_quarantine_ratio_expected_schema(spark) -> None:
    df = spark.createDataFrame([("A", 1), ("A", 1), ("B", 2), (None, 3)], "emp_id string, n int")
    result = check_unique_key(df, ["emp_id", "n"], **DQ)
    assert (result.check_name, result.status, result.failed_count) == ("unique_emp_id_n", "FAIL", 3)
    assert check_unique_key(df.filter("emp_id = 'B'"), ["emp_id"], **DQ).status == "PASS"

    assert check_quarantine_ratio(92, 8, **DQ).status == "PASS"  # exactly 8% is fine
    warn = check_quarantine_ratio(91, 9, **DQ)
    assert (warn.status, warn.failed_count, warn.total_count) == ("WARN", 9, 100)
    assert check_quarantine_ratio(0, 0, **DQ).status == "PASS"

    assert check_expected_schema(df, df.schema, **DQ).status == "PASS"
    wrong = check_expected_schema(df.withColumn("n", F.col("n").cast("string")), df.schema, **DQ)
    assert (wrong.status, wrong.failed_count) == ("FAIL", 1)
