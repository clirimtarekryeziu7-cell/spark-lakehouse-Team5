"""Tests for silver_expenses, silver_invoices and gold_department_finance."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from dq.checks import check_zero_null_eur
from dq.framework import DQGateFailedError
from spark_jobs.common.spark_session import join_path
from spark_jobs.gold import build_department_finance as gold
from spark_jobs.gold.build_department_finance import build_department_finance, department_hr_metrics
from spark_jobs.gold.labor import active_days, costed_timesheets, department_capacity
from spark_jobs.silver import transform_expenses, transform_invoices, transform_invoices_expenses
from spark_jobs.silver.transform_expenses import build_expenses
from spark_jobs.silver.transform_invoices import build_invoices

BATCH = "2026-01-02"
META = "_ingested_at string, _source_file string, _batch_date string, _corrupt_record string"
EXPENSE_SCHEMA = (
    "exp_id string, department string, category string, amount string, currency string, "
    f"expense_date string, {META}"
)
INVOICE_SCHEMA = (
    "inv_id string, client_id string, project_id string, amount string, currency string, "
    f"issued_at string, paid_at string, {META}"
)


def expense(exp_id="E1", amount="100", currency="USD", expense_date=BATCH, **meta):
    values = dict(
        exp_id=exp_id,
        department=meta.pop("department", "Data"),
        category=meta.pop("category", "Training"),
        amount=amount,
        currency=currency,
        expense_date=expense_date,
        _ingested_at=f"{BATCH} 09:00:00",
        _source_file="expenses.csv",
        _batch_date=BATCH,
        _corrupt_record=None,
    )
    values.update(meta)
    return Row(**values)


def invoice(
    inv_id="I1",
    project_id="PRJ_1",
    amount="100",
    currency="EUR",
    issued_at=BATCH,
    paid_at=None,
    **meta,
):
    values = dict(
        inv_id=inv_id,
        client_id="C1",
        project_id=project_id,
        amount=amount,
        currency=currency,
        issued_at=issued_at,
        paid_at=paid_at,
        _ingested_at=f"{BATCH} 09:00:00",
        _source_file="invoices.jsonl",
        _batch_date=BATCH,
        _corrupt_record=None,
    )
    values.update(meta)
    return Row(**values)


def fx(spark):
    """silver_fx_rates_daily sample: 1 USD = 0.92 EUR and 1 EUR = 1.087 USD on the batch date."""
    return spark.createDataFrame(
        [
            Row(calendar_date=date(2026, 1, 2), currency_from="USD", currency_to="EUR", rate=0.92),
            Row(calendar_date=date(2026, 1, 2), currency_from="EUR", currency_to="USD", rate=1.087),
        ]
    )


def projects(spark):
    return spark.createDataFrame([Row(project_id="PRJ_1")])


def expenses_of(spark, *rows):
    return build_expenses(spark.createDataFrame(list(rows), EXPENSE_SCHEMA), fx(spark), BATCH)


def invoices_of(spark, *rows):
    return build_invoices(
        spark.createDataFrame(list(rows), INVOICE_SCHEMA), fx(spark), projects(spark), BATCH
    )


def reasons(quarantine):
    return [r["dq_reasons"] for r in quarantine.collect()]


# ---------- silver_expenses ----------


def test_usd_expense_uses_the_usd_to_eur_rate(spark):
    clean, quarantine = expenses_of(spark, expense())
    assert clean.collect()[0]["amount_eur"] == pytest.approx(92.0)
    assert quarantine.count() == 0


def test_eur_expense_uses_rate_one(spark):
    clean, _ = expenses_of(spark, expense(currency="EUR"))
    row = clean.collect()[0]
    assert (row["rate_to_eur"], row["amount_eur"]) == (1.0, 100.0)


def test_later_ingest_wins_and_older_copy_is_quarantined(spark):
    clean, quarantine = expenses_of(
        spark,
        expense(amount="100", _ingested_at=f"{BATCH} 09:00:00"),
        expense(amount="120", _ingested_at=f"{BATCH} 10:00:00"),
    )
    assert [r["amount"] for r in clean.collect()] == [120.0]
    assert reasons(quarantine) == [["duplicate_exp_id"]]


def test_same_file_near_duplicates_pick_the_same_row_every_run(spark):
    rows = [expense(amount="126.52"), expense(amount="135.28")]
    first, _ = expenses_of(spark, *rows)
    second, _ = expenses_of(spark, *reversed(rows))
    assert first.collect()[0]["amount"] == second.collect()[0]["amount"]


def test_invalid_currency_goes_to_quarantine(spark):
    clean, quarantine = expenses_of(spark, expense(currency="XYZ"))
    assert clean.count() == 0
    assert reasons(quarantine) == [["invalid_currency"]]


def test_non_numeric_amount_goes_to_quarantine(spark):
    _, quarantine = expenses_of(spark, expense(amount="12,50"))
    assert reasons(quarantine) == [["invalid_amount"]]


def test_malformed_expense_keeps_its_raw_text_in_quarantine(spark):
    _, quarantine = expenses_of(
        spark,
        expense(
            exp_id=None,
            amount=None,
            currency=None,
            expense_date=None,
            _corrupt_record="E9,Data,,oops",
        ),
    )
    row = quarantine.collect()[0]
    assert "malformed_record" in row["dq_reasons"]
    assert row["_corrupt_record"] == "E9,Data,,oops"


def test_missing_fx_rate_leaves_null_eur_for_the_hard_check(spark):
    clean, quarantine = expenses_of(spark, expense(currency="CZK"))
    assert clean.collect()[0]["amount_eur"] is None
    assert quarantine.count() == 0


def test_unexpected_expense_date_format_is_quarantined_not_a_crash(spark):
    _, quarantine = expenses_of(spark, expense(expense_date="2026-1-2"))
    assert reasons(quarantine) == [["invalid_date"]]


@pytest.mark.parametrize("amount", ["NaN", "Infinity", "1e400"])
def test_nan_or_infinite_expense_amount_goes_to_quarantine(spark, amount):
    _, quarantine = expenses_of(spark, expense(amount=amount))
    assert reasons(quarantine) == [["invalid_amount"]]


def test_unknown_category_goes_to_quarantine(spark):
    _, quarantine = expenses_of(spark, expense(category="Snacks"))
    assert reasons(quarantine) == [["invalid_category"]]


def test_missing_department_goes_to_quarantine(spark):
    _, quarantine = expenses_of(spark, expense(department=None))
    assert reasons(quarantine) == [["missing_department"]]


def test_same_file_near_duplicates_keep_the_lower_amount(spark):
    clean, _ = expenses_of(spark, expense(amount="135.28"), expense(amount="126.52"))
    assert [r["amount"] for r in clean.collect()] == [126.52]


# ---------- silver_invoices ----------


def test_iso_and_european_dates_are_parsed(spark):
    clean, quarantine = invoices_of(
        spark,
        invoice("I1", issued_at="2026-01-02", paid_at="2026-01-10"),
        invoice("I2", issued_at="02.01.2026", paid_at="05.02.2026"),
    )
    rows = {r["inv_id"]: r for r in clean.collect()}
    assert quarantine.count() == 0
    assert rows["I1"]["paid_date"] == date(2026, 1, 10)
    assert rows["I2"]["issued_date"] == date(2026, 1, 2)
    assert rows["I2"]["paid_date"] == date(2026, 2, 5)


def test_open_invoice_stays_valid(spark):
    clean, quarantine = invoices_of(spark, invoice(paid_at=None))
    assert clean.collect()[0]["paid_date"] is None
    assert quarantine.count() == 0


def test_credit_note_is_kept_with_a_negative_eur_amount(spark):
    clean, _ = invoices_of(spark, invoice(amount="-50", currency="USD"))
    row = clean.collect()[0]
    assert row["is_credit_note"] is True
    assert row["amount_eur"] == pytest.approx(-46.0)
    assert row["net_amount_eur"] == pytest.approx(-46.0)


def test_orphan_project_goes_to_quarantine(spark):
    clean, quarantine = invoices_of(spark, invoice(project_id="PRJ_ORPHAN_9"))
    assert clean.count() == 0
    assert reasons(quarantine) == [["orphan_project_id"]]


def test_unknown_date_format_goes_to_quarantine(spark):
    _, quarantine = invoices_of(spark, invoice(issued_at="2026/01/02"))
    assert reasons(quarantine) == [["invalid_date"]]


def test_unparseable_paid_date_goes_to_quarantine(spark):
    _, quarantine = invoices_of(spark, invoice(paid_at="31.02.2026"))
    assert reasons(quarantine) == [["invalid_date"]]


def test_infinite_invoice_amount_goes_to_quarantine(spark):
    _, quarantine = invoices_of(spark, invoice(amount="Infinity"))
    assert reasons(quarantine) == [["invalid_amount"]]


def test_duplicate_invoice_is_quarantined(spark):
    clean, quarantine = invoices_of(spark, invoice(amount="100"), invoice(amount="200"))
    assert clean.count() == 1
    assert reasons(quarantine) == [["duplicate_inv_id"]]


# ---------- shared check and Gold ----------


def test_zero_null_eur_check_counts_nan_as_missing(spark):
    df = spark.createDataFrame(
        [Row(amount_eur=1.0), Row(amount_eur=float("nan"))], "amount_eur double"
    )
    result = check_zero_null_eur(
        df, "amount_eur", run_id="t", batch_date=BATCH, layer="silver", table_name="x"
    )
    assert result.failed_count == 1


def test_zero_null_eur_check_fails_on_a_null(spark):
    df = spark.createDataFrame([Row(amount_eur=1.0), Row(amount_eur=None)], "amount_eur double")
    result = check_zero_null_eur(
        df, "amount_eur", run_id="t", batch_date=BATCH, layer="silver", table_name="x"
    )
    assert (result.status, result.severity, result.failed_count) == ("FAIL", "ERROR", 1)


def test_department_totals_per_month(spark):
    expenses = spark.createDataFrame(
        [
            Row(
                exp_id="E1",
                department="Data",
                category="Training",
                expense_date=date(2026, 1, 2),
                amount_eur=100.0,
            ),
            Row(
                exp_id="E2",
                department="Data",
                category="Training",
                expense_date=date(2026, 1, 20),
                amount_eur=50.0,
            ),
            Row(
                exp_id="E3",
                department="Data",
                category="Training",
                expense_date=date(2026, 2, 1),
                amount_eur=10.0,
            ),
        ]
    )
    no_hr = spark.createDataFrame(
        [],
        "department string, year_month string, headcount bigint, available_hours double, "
        "billable_hours double, billable_utilization_pct double",
    )
    result = {
        r["year_month"]: (r["total_expense_eur"], r["expense_count"], r["headcount"])
        for r in build_department_finance(expenses, no_hr).collect()
    }
    assert result == {"2026-01": (150.0, 2, None), "2026-02": (10.0, 1, None)}


def hr_tables(spark):
    """E1 works in Data from 1 Jan, moves to Sales on 6 Jan; one 8h day in each department."""
    employees = spark.createDataFrame(
        [
            Row(
                emp_id="E1",
                department="Data",
                hourly_rate_eur=50.0,
                valid_from=date(2026, 1, 1),
                valid_to=date(2026, 1, 5),
                is_active=True,
            ),
            Row(
                emp_id="E1",
                department="Sales",
                hourly_rate_eur=60.0,
                valid_from=date(2026, 1, 6),
                valid_to=date(9999, 12, 31),
                is_active=True,
            ),
        ]
    )
    timesheets = spark.createDataFrame(
        [
            Row(
                ts_id="T1",
                emp_id="E1",
                project_id="P1",
                work_date=date(2026, 1, 2),
                hours=8.0,
                _batch_date=date(2026, 1, 2),
            ),
            Row(
                ts_id="T2",
                emp_id="E1",
                project_id="P1",
                work_date=date(2026, 1, 7),
                hours=8.0,
                _batch_date=date(2026, 1, 7),
            ),
        ]
    )
    return employees, timesheets


def test_headcount_and_utilization_follow_the_department_on_work_date(spark):
    employees, timesheets = hr_tables(spark)
    costed = costed_timesheets(timesheets, employees)
    hr = {
        r["department"]: r
        for r in department_hr_metrics(
            costed, department_capacity(active_days(employees, date(2026, 1, 9)))
        ).collect()
    }
    # Data: Thu 1, Fri 2, Mon 5 = 3 weekdays; Sales: Tue 6 .. Fri 9 = 4 weekdays.
    assert (hr["Data"]["headcount"], hr["Data"]["available_hours"]) == (1, 24.0)
    assert hr["Data"]["billable_utilization_pct"] == pytest.approx(8 / 24 * 100)
    assert (hr["Sales"]["headcount"], hr["Sales"]["billable_hours"]) == (1, 8.0)
    assert hr["Sales"]["billable_utilization_pct"] == pytest.approx(25.0)


# ---------- the whole jobs against Delta ----------


def _delta_bronze(spark, root: str, table: str, schema: str, rows) -> None:
    df = spark.createDataFrame(list(rows), schema)
    df = df.withColumn("_ingested_at", df["_ingested_at"].cast("timestamp")).withColumn(
        "_batch_date", df["_batch_date"].cast("date")
    )
    df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(
        join_path(root, "bronze", table)
    )


def _silver_inputs(spark, root: str) -> None:
    rates = fx(spark)
    rates.withColumn("_batch_date", rates["calendar_date"]).write.format("delta").save(
        join_path(root, "silver", "silver_fx_rates_daily")
    )
    projects(spark).write.format("delta").save(join_path(root, "silver", "silver_projects"))


def _read(spark, root: str, *parts: str):
    return spark.read.format("delta").load(join_path(root, *parts))


def test_expenses_job_rerun_replaces_the_batch(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver_inputs(spark, root)
    _delta_bronze(
        spark,
        root,
        "expenses",
        EXPENSE_SCHEMA,
        [expense("E1"), expense("E1", amount="7"), expense("E2", currency="XYZ")],
    )

    transform_expenses.run(spark, BATCH, root, "run-1")
    counts = transform_expenses.run(spark, BATCH, root, "run-2")

    assert counts == {"read": 3, "valid": 1, "quarantined": 2}
    assert _read(spark, root, "silver", "silver_expenses").count() == 1
    assert _read(spark, root, "silver_quarantine", "expenses").count() == 2
    audit = _read(spark, root, "dq", "dq_audit_results").where("table_name = 'silver_expenses'")
    assert {r["run_id"] for r in audit.collect()} == {"run-2"}
    assert audit.where("status = 'FAIL'").count() == 0


def test_invoices_job_rerun_replaces_the_batch(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver_inputs(spark, root)
    rows = [
        invoice("I1"),
        invoice("I2", amount="-5", currency="USD"),
        invoice("I3", project_id="PRJ_ORPHAN_1"),
    ]
    _delta_bronze(spark, root, "invoices", INVOICE_SCHEMA, rows)

    transform_invoices.run(spark, BATCH, root, "run-1")
    counts = transform_invoices.run(spark, BATCH, root, "run-2")

    assert counts == {"read": 3, "valid": 2, "quarantined": 1}
    assert _read(spark, root, "silver", "silver_invoices").count() == 2
    audit = {
        r["check_name"]: r["status"]
        for r in _read(spark, root, "dq", "dq_audit_results")
        .where("table_name = 'silver_invoices'")
        .collect()
    }
    assert audit["zero_null_amount_eur"] == "PASS"
    assert audit["orphan_project_id"] == "WARN"


def test_missing_fx_rate_stops_the_job_before_silver_is_written(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver_inputs(spark, root)
    _delta_bronze(spark, root, "invoices", INVOICE_SCHEMA, [invoice(currency="CZK")])

    with pytest.raises(DQGateFailedError):
        transform_invoices.run(spark, BATCH, root, "run-1")

    assert not (tmp_path / "silver" / "silver_invoices").exists()
    audit = _read(spark, root, "dq", "dq_audit_results").where(
        "table_name = 'silver_invoices' AND check_name = 'zero_null_amount_eur'"
    )
    assert audit.collect()[0]["status"] == "FAIL"


def test_same_exp_id_on_another_day_is_warned(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver_inputs(spark, root)
    _delta_bronze(spark, root, "expenses", EXPENSE_SCHEMA, [expense("E1", currency="EUR")])
    transform_expenses.run(spark, BATCH, root, "day-1")
    next_day = expense("E1", currency="EUR", expense_date="2026-01-03", _batch_date="2026-01-03")
    _delta_bronze(spark, root, "expenses", EXPENSE_SCHEMA, [next_day])

    transform_expenses.run(spark, "2026-01-03", root, "day-2")

    audit = _read(spark, root, "dq", "dq_audit_results").where(
        "check_name = 'cross_batch_duplicate_exp_id' AND batch_date = DATE '2026-01-03'"
    )
    assert (audit.collect()[0]["status"], audit.collect()[0]["failed_count"]) == ("WARN", 1)


def test_entry_point_still_builds_invoices_when_expenses_fail(spark, tmp_path: Path):
    root = str(tmp_path)
    _silver_inputs(spark, root)
    _delta_bronze(spark, root, "expenses", EXPENSE_SCHEMA, [expense(currency="CZK")])
    _delta_bronze(spark, root, "invoices", INVOICE_SCHEMA, [invoice()])

    with pytest.raises(DQGateFailedError):
        transform_invoices_expenses.run(spark, BATCH, root, "run-1")

    assert _read(spark, root, "silver", "silver_invoices").count() == 1
    assert not (tmp_path / "silver" / "silver_expenses").exists()


def _expense_row(exp_id: str, department: str, category: str, day: date, eur: float) -> Row:
    return Row(
        exp_id=exp_id,
        department=department,
        category=category,
        amount=eur,
        currency="EUR",
        expense_date=day,
        rate_to_eur=1.0,
        amount_eur=eur,
        _batch_date=day,
    )


def _department_inputs(spark, root: str) -> None:
    """Expenses in Jan and Feb; HR data up to Tue 3 Feb (E1 moves Data -> Sales on 6 Jan)."""
    expenses = [
        _expense_row("E1", "Data", "Training", date(2026, 1, 2), 100.0),
        _expense_row("E2", "Sales", "Hardware", date(2026, 1, 2), 50.0),
        _expense_row("E3", "Sales", "Travel", date(2026, 2, 3), 20.0),
    ]
    spark.createDataFrame(expenses).write.format("delta").save(
        join_path(root, "silver", "silver_expenses")
    )
    employees, timesheets = hr_tables(spark)
    february = spark.createDataFrame(
        [
            Row(
                ts_id="T3",
                emp_id="E1",
                project_id="P1",
                work_date=date(2026, 2, 3),
                hours=8.0,
                _batch_date=date(2026, 2, 3),
            ),
        ]
    )
    employees.write.format("delta").save(join_path(root, "silver", "silver_employees_scd2"))
    timesheets.unionByName(february).write.format("delta").save(
        join_path(root, "silver", "silver_timesheets")
    )


def _mart_rows(spark, root: str) -> dict:
    mart = _read(spark, root, "gold", "gold_department_finance").collect()
    return {(r["department"], r["category"], r["year_month"]): r.asDict() for r in mart}


def test_gold_job_rerun_gives_the_same_mart(spark, tmp_path: Path):
    root = str(tmp_path)
    _department_inputs(spark, root)

    gold.run(spark, BATCH, root, "run-1")
    first = _mart_rows(spark, root)
    counts = gold.run(spark, BATCH, root, "run-2")

    audit = _read(spark, root, "dq", "dq_audit_results").where(
        "table_name = 'gold_department_finance'"
    )
    assert counts == {"rows": 3}
    assert _mart_rows(spark, root) == first
    data = first[("Data", "Training", "2026-01")]
    assert (data["headcount"], data["billable_hours"]) == (1, 8.0)
    # Capacity runs to the last day of HR data (3 Feb), not to the run's batch_date (2 Jan):
    # E1 is in Data on Thu 1, Fri 2 and Mon 5 Jan.
    assert data["available_hours"] == 24.0
    sales_feb = first[("Sales", "Travel", "2026-02")]
    assert (sales_feb["headcount"], sales_feb["available_hours"]) == (1, 16.0)  # Mon 2, Tue 3 Feb
    assert audit.where("status = 'FAIL'").count() == 0
    assert {r["run_id"] for r in audit.collect()} == {"run-2"}


def test_rerunning_an_old_date_after_later_data_gives_the_same_mart(spark, tmp_path: Path):
    """Re-running 2 Jan once February is loaded must not change utilization or headcount."""
    root = str(tmp_path)
    _department_inputs(spark, root)

    gold.run(spark, "2026-02-03", root, "latest")
    latest = _mart_rows(spark, root)
    gold.run(spark, BATCH, root, "old-date")

    assert _mart_rows(spark, root) == latest
    assert latest[("Data", "Training", "2026-01")]["billable_utilization_pct"] == pytest.approx(
        8 / 24 * 100
    )
    assert latest[("Sales", "Travel", "2026-02")]["headcount"] == 1


def test_hours_without_capacity_stop_the_job_and_keep_the_mart(spark, tmp_path: Path):
    root = str(tmp_path)
    _department_inputs(spark, root)
    gold.run(spark, "2026-02-03", root, "good")
    before = _mart_rows(spark, root)

    # E1's Sales version is marked inactive without a termination date, so the 7 Jan and 3 Feb
    # timesheets have hours but no matching capacity.
    broken = _read(spark, root, "silver", "silver_employees_scd2").withColumn(
        "is_active", F.col("department") != "Sales"
    )
    broken.write.format("delta").mode("overwrite").save(
        join_path(root, "silver", "silver_employees_scd2")
    )
    with pytest.raises(DQGateFailedError):
        gold.run(spark, "2026-02-03", root, "broken")

    failed = _read(spark, root, "dq", "dq_audit_results").where(
        "run_id = 'broken' AND status = 'FAIL'"
    )
    assert [r["check_name"] for r in failed.collect()] == ["hours_without_capacity"]
    assert _mart_rows(spark, root) == before
