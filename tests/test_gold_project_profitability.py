"""Tests for gold_project_profitability, its summary, and the shared HR labour logic."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import Row

from dq.framework import DQGateFailedError
from spark_jobs.common.spark_session import join_path
from spark_jobs.gold import build_project_profitability as gold
from spark_jobs.gold.build_project_profitability import (
    build_project_profitability,
    build_project_summary,
    quality_checks,
)
from spark_jobs.gold.labor import (
    active_days,
    costed_timesheets,
    data_through,
    department_capacity,
    hours_without_capacity,
    input_not_empty,
    join_problems,
)

OPEN = date(9999, 12, 31)
BATCH = "2026-02-28"


def employees(spark, *versions):
    """SCD2 versions: (emp_id, department, rate, valid_from, valid_to, is_active)."""
    return spark.createDataFrame(
        [
            Row(
                emp_id=e,
                department=d,
                hourly_rate_eur=r,
                valid_from=f,
                valid_to=t,
                is_active=a,
            )
            for e, d, r, f, t, a in versions
        ]
    )


def timesheets(spark, *rows):
    """(ts_id, emp_id, project_id, work_date, hours[, _batch_date]); batch defaults to work_date."""
    return spark.createDataFrame(
        [
            Row(ts_id=i, emp_id=e, project_id=p, work_date=w, hours=h, _batch_date=(b or [w])[0])
            for i, e, p, w, h, *b in rows
        ]
    )


def invoices(spark, *rows):
    """(inv_id, project_id, amount_eur, issued_date)."""
    return spark.createDataFrame(
        [
            Row(
                inv_id=i,
                project_id=p,
                amount_eur=a,
                is_credit_note=a < 0,
                issued_date=d,
                _batch_date=d,
            )
            for i, p, a, d in rows
        ]
    )


def projects(spark, *rows):
    """(project_id, budget_eur)."""
    return spark.createDataFrame(
        [Row(project_id=p, client_id="CLI_1", budget_eur=b, status="Active") for p, b in rows]
    )


def one_employee(spark):
    # E1 earns 50 EUR/h until 14 Jan, then 80 EUR/h.
    return employees(
        spark,
        ("E1", "Data", 50.0, date(2026, 1, 1), date(2026, 1, 14), True),
        ("E1", "Data", 80.0, date(2026, 1, 15), OPEN, True),
    )


def mart(spark, inv, ts, emp, prj):
    rows = build_project_profitability(inv, costed_timesheets(ts, emp), prj).collect()
    return {(r["project_id"], r["year_month"]): r for r in rows}


# ---------- point-in-time labour cost ----------


def test_labor_cost_uses_the_rate_valid_on_work_date(spark):
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 14), 8.0),  # old rate: 8 × 50
        ("T2", "E1", "P1", date(2026, 1, 15), 8.0),  # new rate: 8 × 80
    )
    row = mart(
        spark,
        invoices(spark, ("I1", "P1", 1000.0, date(2026, 1, 5))),
        ts,
        one_employee(spark),
        projects(spark, ("P1", 10000.0)),
    )[("P1", "2026-01")]
    assert row["billable_hours"] == 16.0
    assert row["labor_cost_eur"] == 8 * 50 + 8 * 80
    assert row["employee_count"] == 1


def test_timesheet_without_a_version_is_counted(spark):
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 2), 8.0),
        ("T2", "E9", "P1", date(2026, 1, 2), 8.0),  # no SCD2 version
    )
    assert join_problems(costed_timesheets(ts, one_employee(spark))) == (1, 0, 2)


def test_overlapping_versions_are_counted(spark):
    emp = employees(
        spark,
        ("E1", "Data", 50.0, date(2026, 1, 1), date(2026, 1, 20), True),
        ("E1", "Data", 80.0, date(2026, 1, 15), OPEN, True),
    )
    ts = timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 16), 8.0))
    assert join_problems(costed_timesheets(ts, emp)) == (0, 1, 1)


# ---------- revenue, margin and budget ----------


def test_credit_notes_reduce_net_revenue(spark):
    inv = invoices(
        spark,
        ("I1", "P1", 1000.0, date(2026, 1, 5)),
        ("I2", "P1", -200.0, date(2026, 1, 9)),
    )
    ts = timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 5), 4.0))  # 4 × 50 = 200
    row = mart(spark, inv, ts, one_employee(spark), projects(spark, ("P1", 1000.0)))[
        ("P1", "2026-01")
    ]
    assert row["invoiced_revenue_eur"] == 1000.0
    assert row["credit_notes_eur"] == -200.0
    assert row["net_revenue_eur"] == 800.0
    assert (row["invoice_count"], row["credit_note_count"]) == (1, 1)
    assert row["gross_margin_eur"] == 600.0
    assert row["gross_margin_pct"] == pytest.approx(75.0)
    assert row["budget_utilization_pct"] == pytest.approx(20.0)


def test_month_with_labour_but_no_revenue_has_null_margin_pct(spark):
    ts = timesheets(spark, ("T1", "E1", "P1", date(2026, 2, 2), 2.0))
    inv = invoices(spark, ("I1", "P1", 500.0, date(2026, 1, 5)))
    rows = mart(spark, inv, ts, one_employee(spark), projects(spark, ("P1", 1000.0)))
    jan, feb = rows[("P1", "2026-01")], rows[("P1", "2026-02")]
    assert (jan["labor_cost_eur"], jan["billable_hours"]) == (0.0, 0.0)
    assert feb["net_revenue_eur"] == 0.0
    assert feb["gross_margin_eur"] == -160.0
    assert feb["gross_margin_pct"] is None


def test_budget_burn_is_cumulative(spark):
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 20), 5.0),  # 400
        ("T2", "E1", "P1", date(2026, 2, 3), 10.0),  # 800
    )
    rows = mart(
        spark,
        invoices(spark, ("I1", "P1", 1.0, date(2026, 1, 5))),
        ts,
        one_employee(spark),
        projects(spark, ("P1", 2000.0)),
    )
    assert rows[("P1", "2026-01")]["cumulative_budget_utilization_pct"] == pytest.approx(20.0)
    assert rows[("P1", "2026-02")]["budget_utilization_pct"] == pytest.approx(40.0)
    assert rows[("P1", "2026-02")]["cumulative_budget_utilization_pct"] == pytest.approx(60.0)


def test_missing_budget_gives_null_utilization(spark):
    ts = timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 5), 1.0))
    rows = mart(
        spark,
        invoices(spark, ("I1", "P1", 1.0, date(2026, 1, 5))),
        ts,
        one_employee(spark),
        projects(spark, ("P1", 0.0)),
    )
    assert rows[("P1", "2026-01")]["budget_utilization_pct"] is None


def test_summary_adds_up_the_months(spark):
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 20), 5.0),
        ("T2", "E1", "P1", date(2026, 2, 3), 10.0),
    )
    inv = invoices(
        spark,
        ("I1", "P1", 3000.0, date(2026, 1, 5)),
        ("I2", "P1", -500.0, date(2026, 2, 5)),
    )
    monthly = build_project_profitability(
        inv, costed_timesheets(ts, one_employee(spark)), projects(spark, ("P1", 2400.0))
    )
    [row] = build_project_summary(monthly).collect()
    assert (row["first_month"], row["last_month"], row["active_months"]) == (
        "2026-01",
        "2026-02",
        2,
    )
    assert row["net_revenue_eur"] == 2500.0
    assert row["labor_cost_eur"] == 1200.0
    assert row["gross_margin_pct"] == pytest.approx(52.0)
    assert row["budget_utilization_pct"] == pytest.approx(50.0)


def test_checks_pass_on_clean_data_and_flag_a_missing_rate(spark):
    emp = one_employee(spark)
    inv = invoices(spark, ("I1", "P1", 1000.0, date(2026, 1, 5)))
    prj = projects(spark, ("P1", 10000.0))
    info = {"run_id": "r", "batch_date": BATCH}

    good_ts = timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 5), 8.0))
    costed = costed_timesheets(good_ts, emp)
    monthly = build_project_profitability(inv, costed, prj)
    results = quality_checks(monthly, build_project_summary(monthly), inv, costed, good_ts, **info)
    assert [r.check_name for r in results if r.status == "FAIL"] == []

    bad_ts = timesheets(spark, ("T1", "E9", "P1", date(2026, 1, 5), 8.0))
    costed = costed_timesheets(bad_ts, emp)
    monthly = build_project_profitability(inv, costed, prj)
    results = quality_checks(monthly, build_project_summary(monthly), inv, costed, bad_ts, **info)
    failed = {r.check_name for r in results if r.status == "FAIL"}
    assert "pit_join_no_version" in failed
    assert "not_null_labor_cost_eur" not in failed  # cost is NULL-free, so the join check matters


def test_negative_or_tiny_net_revenue_gives_null_margin_pct(spark):
    ts = timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 5), 20.0))  # 1,000
    inv = invoices(
        spark,
        ("I1", "P1", -500.0, date(2026, 1, 5)),  # credit-only month: net -500
        ("I2", "P2", 0.1, date(2026, 1, 5)),
        ("I3", "P2", 0.2, date(2026, 1, 6)),
        ("I4", "P2", -0.3, date(2026, 1, 7)),  # net is float residue, not 0.0
    )
    rows = mart(spark, inv, ts, one_employee(spark), projects(spark, ("P1", 1.0), ("P2", 1.0)))
    loss = rows[("P1", "2026-01")]
    assert loss["gross_margin_eur"] == -1500.0
    assert loss["gross_margin_pct"] is None  # not +300%
    assert rows[("P2", "2026-01")]["gross_margin_pct"] is None


def test_same_ts_id_in_two_batches_is_not_an_scd2_overlap(spark):
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 5), 8.0, date(2026, 1, 5)),
        ("T1", "E1", "P1", date(2026, 1, 5), 8.0, date(2026, 1, 6)),
    )
    assert join_problems(costed_timesheets(ts, one_employee(spark))) == (0, 0, 2)


def _checks(spark, monthly=None, ts=None):
    """Quality checks on a small clean data set; `monthly` replaces the built mart."""
    emp, prj = one_employee(spark), projects(spark, ("P1", 10000.0))
    inv = invoices(spark, ("I1", "P1", 1000.0, date(2026, 1, 5)))
    ts = ts or timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 5), 8.0))
    costed = costed_timesheets(ts, emp)
    built = build_project_profitability(inv, costed, prj)
    monthly = monthly(built) if monthly else built
    results = quality_checks(
        monthly, build_project_summary(monthly), inv, costed, ts, run_id="r", batch_date=BATCH
    )
    return {r.check_name: r.status for r in results}


def test_revenue_mismatch_fails_both_reconciliations(spark):
    status = _checks(spark, lambda m: m.withColumn("net_revenue_eur", m["net_revenue_eur"] + 1))
    assert status["revenue_reconciliation"] == "FAIL"
    assert status["summary_reconciliation"] == "FAIL"


def test_positive_credit_notes_fail_metric_signs(spark):
    status = _checks(spark, lambda m: m.withColumn("credit_notes_eur", m["invoiced_revenue_eur"]))
    assert status["metric_signs"] == "FAIL"


def test_duplicate_ts_id_across_batches_is_warned(spark):
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 5), 8.0, date(2026, 1, 5)),
        ("T1", "E1", "P1", date(2026, 1, 5), 8.0, date(2026, 1, 6)),
    )
    status = _checks(spark, ts=ts)
    assert status["duplicate_ts_id"] == "WARN"
    assert "FAIL" not in status.values()


# ---------- department capacity (used by gold_department_finance) ----------


def test_capacity_counts_active_weekdays_and_cuts_the_open_end(spark):
    emp = employees(
        spark,
        ("E1", "Data", 50.0, date(2026, 1, 1), OPEN, True),
        ("E2", "Data", 50.0, date(2026, 1, 1), date(2026, 1, 4), True),
        ("E2", "Data", 50.0, date(2026, 1, 5), OPEN, False),  # left on 5 Jan
    )
    # 1–9 Jan 2026: Thu 1, Fri 2, Mon 5 .. Fri 9 = 7 weekdays.
    [row] = department_capacity(active_days(emp, date(2026, 1, 9))).collect()
    assert row["headcount"] == 2
    assert row["available_hours"] == (7 + 2) * 8.0  # E1: 7 weekdays, E2: Thu 1 and Fri 2


def test_capacity_stops_the_day_before_termination(spark):
    # The inactive snapshot arrived on 9 Jan, but the employee left on 6 Jan.
    emp = spark.createDataFrame(
        [
            Row(
                emp_id="E1",
                department="Data",
                hourly_rate_eur=50.0,
                valid_from=date(2026, 1, 1),
                valid_to=date(2026, 1, 8),
                is_active=True,
                termination_date=None,
            ),
            Row(
                emp_id="E1",
                department="Data",
                hourly_rate_eur=50.0,
                valid_from=date(2026, 1, 9),
                valid_to=OPEN,
                is_active=False,
                termination_date=date(2026, 1, 6),
            ),
        ],
        "emp_id string, department string, hourly_rate_eur double, valid_from date, "
        "valid_to date, is_active boolean, termination_date date",
    )
    [row] = department_capacity(active_days(emp, date(2026, 1, 31))).collect()
    assert row["available_hours"] == 3 * 8.0  # Thu 1, Fri 2, Mon 5


def test_data_through_is_the_latest_batch_not_a_mistyped_work_date(spark):
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 5), 8.0),
        ("T2", "E1", "P1", date(2062, 1, 6), 8.0, date(2026, 1, 6)),  # typo in work_date
    )
    assert data_through(ts) == date(2026, 1, 6)


def _gaps(spark, emp, ts, cut):
    """hours_without_capacity with capacity cut at `cut` and HR data up to the latest batch."""
    return hours_without_capacity(
        costed_timesheets(ts, emp), active_days(emp, cut), data_through(ts)
    )


def test_capacity_cut_inside_the_month_is_caught(spark):
    # Hnin's case: re-running 5 Jan with data to 14 Jan used to stop capacity on 5 Jan.
    emp = one_employee(spark)
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 5), 8.0),
        ("T2", "E1", "P1", date(2026, 1, 14), 8.0),
    )
    assert _gaps(spark, emp, ts, date(2026, 1, 14)) == 0
    assert _gaps(spark, emp, ts, date(2026, 1, 5)) == 1


def test_capacity_cut_before_a_later_month_is_caught(spark):
    emp = one_employee(spark)
    ts = timesheets(spark, ("T1", "E1", "P1", date(2026, 2, 3), 8.0))
    assert _gaps(spark, emp, ts, date(2026, 2, 3)) == 0
    assert _gaps(spark, emp, ts, date(2026, 1, 14)) == 1


def test_capacity_check_leaves_other_causes_to_their_own_checks(spark):
    emp = one_employee(spark)
    ts = timesheets(
        spark,
        ("T1", "E1", "P1", date(2026, 1, 5), 8.0),
        ("T2", "E9", "P1", date(2026, 1, 5), 8.0),  # no SCD2 version: pit_join_no_version
        ("T3", "E1", "P1", date(2062, 1, 6), 8.0, date(2026, 1, 6)),  # typo: left to Silver
    )
    assert _gaps(spark, emp, ts, data_through(ts)) == 0


def test_no_hr_data_means_no_capacity(spark):
    assert active_days(one_employee(spark), None).count() == 0


# ---------- the whole job against Delta ----------


def _write(df, root: str, table: str) -> None:
    df.write.format("delta").save(join_path(root, "silver", table))


def _silver(spark, root: str, ts) -> None:
    _write(one_employee(spark), root, "silver_employees_scd2")
    _write(ts, root, "silver_timesheets")
    _write(invoices(spark, ("I1", "P1", 1000.0, date(2026, 1, 5))), root, "silver_invoices")
    _write(projects(spark, ("P1", 10000.0)), root, "silver_projects")


def _read(spark, root: str, *parts: str):
    return spark.read.format("delta").load(join_path(root, *parts))


def test_job_rerun_gives_the_same_marts(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver(spark, root, timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 5), 8.0)))

    gold.run(spark, BATCH, root, "run-1")
    first = {
        t: sorted(_read(spark, root, "gold", t).collect())
        for t in ("gold_project_profitability", "gold_project_profitability_summary")
    }
    counts = gold.run(spark, BATCH, root, "run-2")

    for table, rows in first.items():
        assert sorted(_read(spark, root, "gold", table).collect()) == rows
    audit = _read(spark, root, "dq", "dq_audit_results").where("layer = 'gold'")
    assert counts == {"rows": 1, "projects": 1}
    assert _read(spark, root, "gold", "gold_project_profitability").count() == 1
    assert _read(spark, root, "gold", "gold_project_profitability_summary").count() == 1
    assert audit.where("status = 'FAIL'").count() == 0
    assert {r["run_id"] for r in audit.collect()} == {"run-2"}


def test_missing_rate_stops_the_job_before_gold_is_written(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver(spark, root, timesheets(spark, ("T1", "E9", "P1", date(2026, 1, 5), 8.0)))

    with pytest.raises(DQGateFailedError):
        gold.run(spark, BATCH, root, "run-1")

    failed = _read(spark, root, "dq", "dq_audit_results").where("status = 'FAIL'")
    assert {r["check_name"] for r in failed.collect()} >= {"pit_join_no_version"}
    assert not (tmp_path / "gold" / "gold_project_profitability").exists()
    assert not (tmp_path / "gold" / "gold_project_profitability_summary").exists()


def test_empty_input_check_flags_only_the_empty_one(spark):
    info = {"run_id": "r", "batch_date": BATCH, "layer": "gold", "table_name": "t"}
    empty = invoices(spark, ("I1", "P1", 1.0, date(2026, 1, 5))).limit(0)
    results = input_not_empty({"invoices": empty, "projects": projects(spark, ("P1", 1.0))}, **info)
    assert {r.check_name: r.status for r in results} == {
        "input_not_empty_invoices": "FAIL",
        "input_not_empty_projects": "PASS",
    }


def test_empty_silver_input_stops_the_job_and_keeps_the_marts(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver(spark, root, timesheets(spark, ("T1", "E1", "P1", date(2026, 1, 5), 8.0)))
    gold.run(spark, BATCH, root, "good")
    before = sorted(_read(spark, root, "gold", "gold_project_profitability").collect())

    path = join_path(root, "silver", "silver_invoices")
    spark.read.format("delta").load(path).limit(0).write.format("delta").mode("overwrite").save(
        path
    )
    with pytest.raises(DQGateFailedError):
        gold.run(spark, BATCH, root, "empty")

    failed = _read(spark, root, "dq", "dq_audit_results").where(
        "run_id = 'empty' AND status = 'FAIL'"
    )
    assert "input_not_empty_invoices" in {r["check_name"] for r in failed.collect()}
    assert sorted(_read(spark, root, "gold", "gold_project_profitability").collect()) == before
