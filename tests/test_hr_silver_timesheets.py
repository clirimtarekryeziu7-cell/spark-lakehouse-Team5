"""Tests for `silver_timesheets`: dedup tie-breaker, quarantine rules, point-in-time zombies."""

from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from spark_jobs.bronze.ingest_hr import EMPLOYEES_RAW_SCHEMA, TIMESHEETS_RAW_SCHEMA
from spark_jobs.common.io import add_bronze_metadata, replace_partition, write_full_load
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver import transform_employees_scd2, transform_timesheets
from spark_jobs.silver.transform_timesheets import SILVER_TIMESHEETS_SCHEMA

D1, D2, D3 = "2026-01-01", "2026-01-02", "2026-01-03"


def _emp(emp_id: str, snapshot: str, leaves_on: str | None = None, **overrides) -> tuple:
    left = leaves_on is not None and snapshot >= leaves_on
    values = dict(
        emp_id=emp_id,
        full_name=emp_id,
        department="Data",
        role="Engineer",
        seniority_level="Mid",
        hourly_rate_eur="50.0",
        hire_date="2023-01-01",
        last_promotion_date=None,
        work_mode="Remote",
        distance_km="1.0",
        manager_id=None,
        is_active="false" if left else "true",
        termination_date=leaves_on if left else None,
        churn_type="voluntary" if left else None,
        snapshot_date=snapshot,
        _corrupt_record=None,
    )
    values.update(overrides)
    return tuple(values[f.name] for f in EMPLOYEES_RAW_SCHEMA.fields)


def _ts(ts_id, emp_id, project_id, work_date, hours) -> tuple:
    return (ts_id, emp_id, project_id, date.fromisoformat(work_date), hours)


TIMESHEETS = {
    D1: [
        _ts("T1", "E1", "P1", D1, 8.0),
        _ts("T2", "E1", "P1", D1, 4.0),  # exact duplicate pair
        _ts("T2", "E1", "P1", D1, 4.0),
        _ts("T3", "E1", "P1", D1, 3.0),  # near duplicate: lower hours wins
        _ts("T3", "E1", "P1", D1, 2.5),
        _ts("T4", "E1", "P1", D1, 30.0),  # invalid copy loses to the valid one
        _ts("T4", "E1", "P1", D1, 4.0),
        _ts("T5", "E1", "P1", D1, -1.0),  # both copies invalid
        _ts("T5", "E1", "P1", D1, -2.0),
        _ts("T6", "E1", None, D1, 2.0),
        _ts("T7", "E1", "P1", D1, 0.0),
        _ts("T8", "E1", "P1", D1, 25.0),
        _ts("T9", "E1", "PRJ_ORPHAN_1", D1, 2.0),
        _ts("T10", "EMP_X", "P1", D1, 2.0),
        _ts("T11", "E2", "P1", D1, 6.0),  # E2 still employed on D1
    ],
    D2: [
        _ts("T20", "E2", "P1", D2, 6.0),  # E2 leaves on D2: work_date >= termination_date
        _ts("T21", "E1", "P1", D2, 7.0),
        _ts("T22", "E3", "P1", D2, 3.0),  # E3 leaves on D2, but that snapshot is invalid
    ],
    D3: [
        _ts("T30", "E2", "P1", D3, 5.0),  # after leaving
        _ts("T1", "E1", "P1", D3, 1.0),  # ts_id already used on D1
    ],
}


@pytest.fixture
def lakehouse(spark, tmp_path: Path) -> Path:
    root = tmp_path / "lakehouse"
    for d in (D1, D2, D3):
        # E3 leaves on D2 but its D2 snapshot has an invalid department (quarantined by SCD2).
        e3_extra = {"department": "Marketing"} if d == D2 else {}
        emps = spark.createDataFrame(
            [_emp("E1", d), _emp("E2", d, leaves_on=D2), _emp("E3", d, leaves_on=D2, **e3_extra)],
            EMPLOYEES_RAW_SCHEMA,
        )
        replace_partition(
            spark, add_bronze_metadata(emps, d), join_path(str(root), "bronze", "employees"), d
        )
        ts = spark.createDataFrame(TIMESHEETS[d], TIMESHEETS_RAW_SCHEMA)
        replace_partition(
            spark, add_bronze_metadata(ts, d), join_path(str(root), "bronze", "timesheets"), d
        )
    # Only `silver_projects` is written: the job must not fall back to `bronze/projects`.
    projects = spark.createDataFrame(
        [("P1", "C1", 1000.0, "Active")],
        "project_id string, client_id string, budget_eur double, status string",
    )
    write_full_load(projects, join_path(str(root), "silver", "silver_projects"))
    transform_employees_scd2.run(spark, D3, lakehouse_root=str(root), run_id="scd2")
    return root


def _run(spark, root: Path, d: str) -> dict:
    return transform_timesheets.run(spark, d, lakehouse_root=str(root), run_id=f"ts-{d}")


def _load(spark, root: Path, *parts: str):
    return spark.read.format("delta").load(join_path(str(root), *parts))


def test_dedup_and_quarantine_rules(spark, lakehouse: Path) -> None:
    counts = _run(spark, lakehouse, D1)
    assert counts == {
        "raw": 15,
        "valid": 5,  # T1, T2, T3, T4, T11
        "duplicates": 4,
        "quarantined_invalid": 6,  # T5..T10
        "zombies": 0,
    }

    valid = {
        r.ts_id: r.hours for r in _load(spark, lakehouse, "silver", "silver_timesheets").collect()
    }
    assert valid == {"T1": 8.0, "T2": 4.0, "T3": 2.5, "T4": 4.0, "T11": 6.0}

    q = _load(spark, lakehouse, "silver_quarantine", "timesheets").collect()
    reasons = sorted((r.ts_id, r.hours, tuple(r.dq_reasons)) for r in q)
    assert reasons == [
        ("T10", 2.0, ("unknown_emp_id",)),
        ("T2", 4.0, ("duplicate_ts_id",)),
        ("T3", 3.0, ("duplicate_ts_id",)),
        ("T4", 30.0, ("duplicate_ts_id", "hours_exceed_24")),  # extra copy keeps all reasons
        ("T5", -2.0, ("non_positive_hours",)),  # both invalid: lower hours kept, then quarantined
        ("T5", -1.0, ("duplicate_ts_id", "non_positive_hours")),
        ("T6", 2.0, ("missing_project_id",)),
        ("T7", 0.0, ("non_positive_hours",)),
        ("T8", 25.0, ("hours_exceed_24",)),
        ("T9", 2.0, ("unknown_project_id",)),
    ]
    # Every Bronze row is either valid or quarantined.
    assert len(valid) + len(q) == len(TIMESHEETS[D1])


def test_post_termination_uses_earliest_termination_date(spark, lakehouse: Path) -> None:
    for d in (D1, D2, D3):
        _run(spark, lakehouse, d)
    valid = {r.ts_id for r in _load(spark, lakehouse, "silver", "silver_timesheets").collect()}
    assert "T11" in valid  # E2 before leaving: kept
    q = {
        r.ts_id: r.dq_reasons
        for r in _load(spark, lakehouse, "silver_quarantine", "timesheets").collect()
    }
    assert q["T20"] == ["post_termination_entry"]  # on the termination day
    assert q["T30"] == ["post_termination_entry"]
    # E3's termination-day snapshot (D2) was quarantined by the SCD2 job, so the version
    # valid on D2 is still the active one; the termination from D3's snapshot still catches it.
    assert q["T22"] == ["post_termination_entry"]


def test_audit_checks_and_gate(spark, lakehouse: Path) -> None:
    for d in (D1, D2, D3):
        _run(spark, lakehouse, d)
    audit = _load(spark, lakehouse, "dq", "dq_audit_results")
    # One table name for every check of this job, so the DQ dashboard shows a single table.
    assert {r.table_name for r in audit.select("table_name").distinct().collect()} >= {
        "silver_timesheets"
    }
    assert "timesheets" not in {r.table_name for r in audit.select("table_name").collect()}
    audit = audit.filter(F.col("table_name") == "silver_timesheets")
    by_day = {}
    for r in audit.collect():
        by_day.setdefault(r.batch_date.isoformat(), {})[r.check_name] = r

    d1 = by_day[D1]
    assert set(d1) == {
        "row_reconciliation",
        "expected_schema",
        "not_null_ts_id",
        "unique_ts_id",
        "row_count",
        "quarantine_ratio",
        "duplicate_rate",
        "zombie_timesheets",
        "cross_batch_duplicate_ts_id",
        "unknown_emp_id",
        "unknown_project_id",
    }
    for name in ("row_reconciliation", "expected_schema", "not_null_ts_id", "unique_ts_id"):
        assert d1[name].status == "PASS"
    assert (d1["duplicate_rate"].status, d1["duplicate_rate"].failed_count) == ("WARN", 4)
    # All quarantined rows (6 rule violations + 4 duplicate copies) / all 15 Bronze rows.
    assert (d1["quarantine_ratio"].failed_count, d1["quarantine_ratio"].total_count) == (10, 15)
    assert d1["zombie_timesheets"].status == "PASS"
    for name in ("unknown_emp_id", "unknown_project_id"):  # T10 and T9, of 11 kept entries
        assert (d1[name].status, d1[name].failed_count, d1[name].total_count) == ("WARN", 1, 11)
        assert (by_day[D2][name].status, by_day[D2][name].failed_count) == ("PASS", 0)

    assert (
        by_day[D2]["zombie_timesheets"].status,
        by_day[D2]["zombie_timesheets"].failed_count,
    ) == ("WARN", 2)  # T20 and T22
    cross = by_day[D3]["cross_batch_duplicate_ts_id"]
    assert (cross.status, cross.failed_count) == ("WARN", 1)  # T1 also in D1's partition


def test_rerun_is_idempotent_and_keeps_other_dates(spark, lakehouse: Path) -> None:
    for d in (D1, D2):
        _run(spark, lakehouse, d)
    first = _run(spark, lakehouse, D1)
    again = _run(spark, lakehouse, D1)
    assert first == again

    silver = _load(spark, lakehouse, "silver", "silver_timesheets")
    assert silver.filter(F.col("_batch_date") == F.lit(D1).cast("date")).count() == 5
    assert silver.filter(F.col("_batch_date") == F.lit(D2).cast("date")).count() == 1
    q = _load(spark, lakehouse, "silver_quarantine", "timesheets")
    assert q.filter(F.col("_batch_date") == F.lit(D1).cast("date")).count() == 10


def test_output_schema(spark, lakehouse: Path) -> None:
    _run(spark, lakehouse, D1)
    df = _load(spark, lakehouse, "silver", "silver_timesheets")
    assert {f.name: f.dataType for f in df.schema.fields} == {
        f.name: f.dataType for f in SILVER_TIMESHEETS_SCHEMA.fields
    }


def test_missing_scd2_table_fails_clearly(spark, tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="transform_employees_scd2"):
        transform_timesheets.run(spark, D1, lakehouse_root=str(tmp_path / "empty"))


def test_missing_silver_projects_fails_clearly(spark, lakehouse: Path) -> None:
    shutil.rmtree(lakehouse / "silver" / "silver_projects")
    with pytest.raises(FileNotFoundError, match="transform_projects"):
        _run(spark, lakehouse, D1)


def test_nan_hours_only_reported_as_missing(spark) -> None:
    batch = spark.createDataFrame(
        [_ts("T1", "E1", "P1", D1, float("nan"))], TIMESHEETS_RAW_SCHEMA
    ).withColumn("_source_file", F.lit("f"))
    employees = spark.sql(
        f"SELECT 'E1' AS emp_id, DATE '{D1}' AS valid_from, DATE '9999-12-31' AS valid_to, "
        "CAST(NULL AS DATE) AS termination_date"
    )
    projects = spark.sql("SELECT 'P1' AS project_id")
    rows = transform_timesheets.validate_timesheets(
        transform_timesheets.dedup_timesheets(batch), employees, projects
    ).collect()
    assert [r.dq_reasons for r in rows] == [["missing_hours"]]
