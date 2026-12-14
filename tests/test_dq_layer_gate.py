"""Silver / Gold DQ gate: what stops the pipeline and what does not."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone

import pytest

from dq.framework import DQCheckResult, DQGateFailedError, write_audit_results
from spark_jobs.common.dq_layer_gate import (
    CHURN_TABLE,
    EXPECTED_TABLES,
    REQUIRED_CHECKS,
    SURVEY_TABLES,
    expected_tables,
    find_problems,
    run,
)

DAY = "2026-01-08"


def _result(table, check="row_count", status="PASS", severity="ERROR", run_id="r1", layer="silver"):
    return DQCheckResult(
        run_id=run_id,
        batch_date=date.fromisoformat(DAY),
        layer=layer,
        table_name=table,
        check_name=check,
        severity=severity,
        status=status,
        failed_count=0 if status == "PASS" else 3,
        total_count=10,
        checked_at=datetime.now(timezone.utc),
    )


def _layer(tables, **kwargs):
    return [_result(t, c, **kwargs) for t in tables for c in REQUIRED_CHECKS.get(t, ("row_count",))]


def _problems(results, expected, run_id="r1"):
    return find_problems([vars(r) for r in results], expected, run_id)


def test_passes_with_all_tables_and_a_warning():
    rows = _layer(EXPECTED_TABLES["silver"])
    rows.append(_result("silver_timesheets", "quarantine_ratio", "WARN", "WARN"))
    assert _problems(rows, EXPECTED_TABLES["silver"]) == []


def test_failed_error_check_stops_even_for_a_table_that_is_not_listed():
    rows = [_result("silver_crm_events"), _result("silver_new", "unique_id", "FAIL")]
    assert _problems(rows, ["silver_crm_events"]) == ["silver_new.unique_id failed (3/10)"]


def test_failed_manual_run_for_a_later_churn_wave_does_not_stop_the_dag():
    rows = [_result(CHURN_TABLE), _result(f"{CHURN_TABLE}_wave_2", "unique_id", "FAIL")]
    assert _problems(rows, [CHURN_TABLE]) == []
    rows.append(_result(CHURN_TABLE, "unique_id", "FAIL"))  # wave 1 is built by the DAG
    assert _problems(rows, [CHURN_TABLE]) == [f"{CHURN_TABLE}.unique_id failed (3/10)"]


def test_table_without_results_stops():
    assert _problems([], ["silver_crm_events"]) == ["silver_crm_events: no DQ results"]


def test_results_of_another_run_do_not_count():
    rows = [_result("silver_crm_events", run_id="yesterday")]
    assert _problems(rows, ["silver_crm_events"]) == [
        "silver_crm_events: only results of another run"
    ]
    assert _problems(rows, ["silver_crm_events"], run_id=None) == []


def test_missing_required_check_stops():
    rows = [_result("silver_expenses")]
    assert _problems(rows, ["silver_expenses"]) == [
        "silver_expenses: check zero_null_amount_eur is missing"
    ]


@pytest.mark.parametrize(
    "table, check", [("silver_clients", "not_null_client_id"), ("silver_projects", None)]
)
def test_empty_dimension_stops(table, check):
    empty = replace(_result(table, check or "not_null_project_id"), total_count=0)
    assert _problems([empty], [table]) == [f"{table}: table is empty"]


def test_survey_tables_expected_from_the_first_survey_date_on(spark, tmp_path):
    root = str(tmp_path)
    audit = f"{root}/dq/dq_audit_results"
    with pytest.raises(DQGateFailedError, match="no DQ results"):
        run(spark, "silver", DAY, root, "r1")

    write_audit_results(spark, _layer(EXPECTED_TABLES["silver"]), audit)
    assert run(spark, "silver", DAY, root, "r1")["tables"] == len(EXPECTED_TABLES["silver"])
    with pytest.raises(DQGateFailedError):
        run(spark, "silver", "2026-01-09", root, "r1")  # another batch date does not count

    # Surveys arrive on Jan 9: Jan 8 still passes when it is (partly) re-run afterwards.
    surveys = f"{root}/bronze/employee_surveys"
    spark.sql("SELECT DATE '2026-01-09' AS _batch_date").write.format("delta").save(surveys)
    run(spark, "silver", DAY, root, "r1")
    spark.sql("SELECT DATE '2026-01-08' AS _batch_date").write.format("delta").mode("append").save(
        surveys
    )
    with pytest.raises(DQGateFailedError, match="silver_survey_responses: no DQ results"):
        run(spark, "silver", DAY, root, "r1")
    write_audit_results(spark, _layer(SURVEY_TABLES["silver"]), audit)
    run(spark, "silver", DAY, root, "r1")


def test_churn_features_expected_only_when_wave_1_is_there(spark, tmp_path):
    root = str(tmp_path)
    spark.sql("SELECT DATE '2026-01-08' AS _batch_date").write.format("delta").save(
        f"{root}/bronze/employee_surveys"
    )
    responses = f"{root}/silver/silver_survey_responses"
    spark.sql("SELECT 3 AS survey_wave").write.format("delta").save(responses)
    tables = expected_tables(spark, root, "gold", DAY)
    assert "gold_hr_attrition" in tables and CHURN_TABLE not in tables
    spark.sql("SELECT 1 AS survey_wave").write.format("delta").mode("append").save(responses)
    assert CHURN_TABLE in expected_tables(spark, root, "gold", DAY)
