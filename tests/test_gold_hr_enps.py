"""Tests for the HR / eNPS Gold marts on a small hand-computable Silver fixture.

Employees (all Mid seniority except E4):
- E1 Data/Remote, rate 50, stays.
- E2 Data/Remote, rate 60, moves to Sales on Jan 10 (same work mode).
- E3 Data/Hybrid, rate 40, leaves voluntarily on Feb 1.
- E4 Sales/Senior/Onsite, rate 70, leaves involuntarily on Jan 5 (before the wave).
Wave 1 = Jan 9–10 (E1 promoter Jan 9, E3 passive Jan 9, E2 detractor Jan 10); wave 2 = Mar 2 (E1).
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from spark_jobs.common.spark_session import join_path
from spark_jobs.gold import (
    build_employee_churn_features,
    build_hr_attrition,
    build_hr_enps_analytics,
    build_survey_comments,
)
from spark_jobs.silver.transform_employees_scd2 import SILVER_EMPLOYEES_SCD2_SCHEMA
from spark_jobs.silver.transform_surveys import (
    SILVER_SURVEY_ANSWERS_SCHEMA,
    SILVER_SURVEY_RESPONSES_SCHEMA,
)
from spark_jobs.silver.transform_timesheets import SILVER_TIMESHEETS_SCHEMA

d = date.fromisoformat
OPEN = d("9999-12-31")


def version(emp, dept, mode, rate, start, end, seniority="Mid", left_on=None, churn=None):
    return dict(
        emp_id=emp,
        full_name=emp,
        department=dept,
        role="Analyst",
        seniority_level=seniority,
        hourly_rate_eur=float(rate),
        hire_date=d("2023-01-01"),
        last_promotion_date=d("2024-01-01"),
        work_mode=mode,
        distance_km=5.0,
        manager_id="M1",
        is_active=left_on is None,
        termination_date=d(left_on) if left_on else None,
        churn_type=churn,
        valid_from=d(start),
        valid_to=OPEN if end is None else d(end),
        is_current=end is None,
    )


SCD2 = [
    version("E1", "Data", "Remote", 50, "2026-01-01", None),
    version("E2", "Data", "Remote", 60, "2026-01-01", "2026-01-09"),
    version("E2", "Sales", "Remote", 60, "2026-01-10", None),
    version("E3", "Data", "Hybrid", 40, "2026-01-01", "2026-01-31"),
    version(
        "E3", "Data", "Hybrid", 40, "2026-02-01", None, left_on="2026-02-01", churn="voluntary"
    ),
    version("E4", "Sales", "Onsite", 70, "2026-01-01", "2026-01-04", seniority="Senior"),
    version(
        "E4",
        "Sales",
        "Onsite",
        70,
        "2026-01-05",
        None,
        seniority="Senior",
        left_on="2026-01-05",
        churn="involuntary",
    ),
]

CATEGORY = {10: "Promoter", 8: "Passive", 3: "Detractor", 9: "Promoter"}


def response(emp, wave, day, enps, comment=None):
    return dict(
        survey_id=f"SRV-{day.replace('-', '')}-{wave}-{emp}",
        emp_id=emp,
        survey_wave=wave,
        survey_date=d(day),
        submitted_at=datetime.fromisoformat(f"{day}T09:00:00"),
        enps_score=enps,
        enps_category=CATEGORY[enps],
        overall_comment=comment,
        has_overall_comment=comment is not None,
        answer_count=2,
        _batch_date=d(day),
    )


RESPONSES = [
    response("E1", 1, "2026-01-09", 10, comment="great place"),
    response("E3", 1, "2026-01-09", 8),
    response("E2", 1, "2026-01-10", 3, comment="too much overtime"),
    response("E1", 2, "2026-03-02", 9),
]


def answer(emp, wave, day, qid, score, text):
    return dict(
        survey_id=f"SRV-{day.replace('-', '')}-{wave}-{emp}",
        emp_id=emp,
        survey_wave=wave,
        survey_date=d(day),
        question_id=qid,
        dimension="dim",
        numeric_score=score,
        scale_min=1,
        scale_max=5,
        written_answer=text,
        has_written_comment=text is not None,
        _batch_date=d(day),
    )


ANSWERS = [
    answer("E1", 1, "2026-01-09", "Q02", 5, "balanced"),
    answer("E1", 1, "2026-01-09", "Q05", 4, None),
    answer("E3", 1, "2026-01-09", "Q02", 3, None),
    answer("E2", 1, "2026-01-10", "Q02", 1, "exhausted"),
    answer("E1", 2, "2026-03-02", "Q02", 2, None),
]

TIMESHEETS = [
    dict(ts_id="T1", emp_id="E1", project_id="P1", work_date=d("2026-01-02"), hours=8.0),
    dict(ts_id="T2", emp_id="E1", project_id="P1", work_date=d("2026-01-03"), hours=4.0),  # Sat
    dict(ts_id="T3", emp_id="E1", project_id="P1", work_date=d("2026-01-20"), hours=10.0),  # late
    dict(ts_id="T4", emp_id="E3", project_id="P1", work_date=d("2026-01-05"), hours=6.0),
]


def _write(spark, root: Path, table: str, rows: list[dict], schema) -> None:
    names = [f.name for f in schema.fields]
    # Timesheets default to arriving on their work date (`_batch_date = work_date`).
    data = [
        tuple(
            (r.get("_batch_date") or r.get("work_date")) if n == "_batch_date" else r.get(n)
            for n in names
        )
        for r in rows
    ]
    spark.createDataFrame(data, schema).write.format("delta").mode("overwrite").save(
        join_path(str(root), "silver", table)
    )


@pytest.fixture
def lakehouse(spark, tmp_path: Path) -> Path:
    root = tmp_path / "lakehouse"
    _write(spark, root, "silver_employees_scd2", SCD2, SILVER_EMPLOYEES_SCD2_SCHEMA)
    _write(spark, root, "silver_survey_responses", RESPONSES, SILVER_SURVEY_RESPONSES_SCHEMA)
    _write(spark, root, "silver_survey_answers", ANSWERS, SILVER_SURVEY_ANSWERS_SCHEMA)
    _write(spark, root, "silver_timesheets", TIMESHEETS, SILVER_TIMESHEETS_SCHEMA)
    return root


def _gold(spark, root: Path, table: str):
    return spark.read.format("delta").load(join_path(str(root), "gold", table))


def _data_reaches(spark, root: Path, day: str, extra: list[dict] | None = None) -> None:
    """Make Silver hold data up to `day` (labels / windows observe the data, not batch_date)."""
    rows = (
        TIMESHEETS
        + (extra or [])
        + [dict(ts_id=f"T-{day}", emp_id="E2", project_id="P1", work_date=d(day), hours=1.0)]
    )
    _write(spark, root, "silver_timesheets", rows, SILVER_TIMESHEETS_SCHEMA)


def test_hr_enps_analytics_cells(spark, lakehouse: Path) -> None:
    counts = build_hr_enps_analytics.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    assert counts["respondents"] == 4
    rows = {
        (r.department, r.work_mode, r.survey_wave): r
        for r in _gold(spark, lakehouse, "gold_hr_enps_analytics").collect()
    }
    data_remote = rows[("Data", "Remote", 1)]
    assert (data_remote.respondent_count, data_remote.enps_score, data_remote.avg_q02) == (
        1,
        100.0,
        5.0,
    )
    assert data_remote.headcount == 2  # E1 + E2 (still in Data on Jan 9)

    sales_remote = rows[("Sales", "Remote", 1)]  # E2 answered on Jan 10, after moving
    assert (sales_remote.respondent_count, sales_remote.enps_score, sales_remote.avg_q02) == (
        1,
        -100.0,
        1.0,
    )
    assert (sales_remote.headcount, sales_remote.voluntary_attrition_rate) == (0, None)

    data_hybrid = rows[("Data", "Hybrid", 1)]  # E3 passive, leaves Feb 1 (within 90 days)
    assert (data_hybrid.enps_score, data_hybrid.headcount) == (0.0, 1)
    assert (data_hybrid.voluntary_terminations, data_hybrid.voluntary_attrition_rate) == (1, 1.0)
    assert data_hybrid.attrition_window_end == d("2026-04-08")
    assert data_hybrid.attrition_window_complete is False

    assert ("Sales", "Onsite", 1) not in rows  # E4 left before the wave
    # Driver averages carry their answer counts: Q02 has 1 answer in each wave-1 cell, Q05 only E1.
    assert (data_remote.n_q02, data_remote.n_q05, data_hybrid.n_q05) == (1, 1, 0)

    # Completeness follows the data, not batch_date: a later batch_date alone changes nothing...
    build_hr_enps_analytics.run(spark, "2026-04-08", lakehouse_root=str(lakehouse))
    cell = "department = 'Data' AND work_mode = 'Hybrid' AND survey_wave = 1"
    assert (
        _gold(spark, lakehouse, "gold_hr_enps_analytics")
        .filter(cell)
        .first()
        .attrition_window_complete
        is False
    )
    # ...data reaching the window's last day does, and re-running an old date keeps it.
    _data_reaches(spark, lakehouse, "2026-04-08")
    build_hr_enps_analytics.run(spark, "2026-01-12", lakehouse_root=str(lakehouse))
    assert (
        _gold(spark, lakehouse, "gold_hr_enps_analytics")
        .filter(cell)
        .first()
        .attrition_window_complete
        is True
    )


def test_churn_features_point_in_time_and_label(spark, lakehouse: Path) -> None:
    counts = build_employee_churn_features.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    assert counts == {"rows": 3, "responded": 3, "churned": 1, "label_unobserved": 2}
    rows = {r.emp_id: r for r in _gold(spark, lakehouse, "gold_employee_churn_features").collect()}
    assert set(rows) == {"E1", "E2", "E3"}  # E4 left before the cut-off

    e1 = rows["E1"]
    assert (e1.cutoff_date, e1.as_of_date) == (d("2026-01-11"), d("2026-01-10"))
    # Jan 20 timesheet is after the cut-off: not used.
    assert (e1.days_worked, e1.total_hours, e1.avg_daily_hours, e1.weekend_days_worked) == (
        2,
        12.0,
        6.0,
        1,
    )
    assert (e1.compa_ratio, e1.peer_median_rate_eur) == (1.1111, 45.0)  # Data/Mid: 50 & 40
    assert (e1.enps_score, e1.q02_score, e1.q05_score) == (10, 5.0, 4.0)  # wave 1, not wave 2
    assert e1.churned_within_quarter is None and e1.label_observed is False

    assert (rows["E2"].department, rows["E2"].compa_ratio) == ("Sales", 1.0)  # as of Jan 10
    e3 = rows["E3"]
    assert (e3.churned_within_quarter, e3.churn_type) == (1, "voluntary")  # known before horizon

    def labels():
        return {
            r.emp_id: r.churned_within_quarter
            for r in _gold(spark, lakehouse, "gold_employee_churn_features").collect()
        }

    _data_reaches(spark, lakehouse, "2026-04-10")  # horizon = Jan 11 + 89 days
    build_employee_churn_features.run(spark, "2026-04-10", lakehouse_root=str(lakehouse))
    assert labels() == {"E1": 0, "E2": 0, "E3": 1}
    # Re-running an old batch_date must not turn observed 0s back into NULLs.
    build_employee_churn_features.run(spark, "2026-01-12", lakehouse_root=str(lakehouse))
    assert labels() == {"E1": 0, "E2": 0, "E3": 1}


def test_backdated_termination_still_counts(spark, lakehouse: Path) -> None:
    # E2's first inactive snapshot is Feb 1, but it reports a termination date of Jan 9.
    backdated = [r for r in SCD2 if r["emp_id"] != "E2"] + [
        version("E2", "Data", "Remote", 60, "2026-01-01", "2026-01-09"),
        version("E2", "Sales", "Remote", 60, "2026-01-10", "2026-01-31"),
        version(
            "E2",
            "Sales",
            "Remote",
            60,
            "2026-02-01",
            None,
            left_on="2026-01-09",
            churn="involuntary",
        ),
    ]
    _write(spark, lakehouse, "silver_employees_scd2", backdated, SILVER_EMPLOYEES_SCD2_SCHEMA)
    build_employee_churn_features.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    e2 = _gold(spark, lakehouse, "gold_employee_churn_features").filter("emp_id = 'E2'").first()
    assert (e2.churned_within_quarter, e2.churn_type) == (1, "involuntary")
    build_hr_enps_analytics.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    cell = (
        _gold(spark, lakehouse, "gold_hr_enps_analytics")
        .filter("department = 'Data' AND work_mode = 'Remote' AND survey_wave = 1")
        .first()
    )
    assert (cell.headcount, cell.involuntary_terminations) == (2, 1)


def test_late_arriving_timesheet_is_not_a_feature(spark, lakehouse: Path) -> None:
    # Worked on Jan 5 (before the cut-off) but only delivered on Jan 12 (after it).
    late = dict(
        ts_id="T-late",
        emp_id="E1",
        project_id="P1",
        work_date=d("2026-01-05"),
        hours=7.0,
        _batch_date=d("2026-01-12"),
    )
    _write(spark, lakehouse, "silver_timesheets", TIMESHEETS + [late], SILVER_TIMESHEETS_SCHEMA)
    build_employee_churn_features.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    e1 = _gold(spark, lakehouse, "gold_employee_churn_features").filter("emp_id = 'E1'").first()
    assert (e1.days_worked, e1.total_hours) == (2, 12.0)


def test_late_arriving_survey_uses_its_survey_date(spark, lakehouse: Path, monkeypatch) -> None:
    # E2 answers on Jan 9, still in Data, but the survey is delivered on Jan 12, when E2 is in
    # Sales. Last survey date = Jan 9, so the cut-off is Jan 10.
    late = {"_batch_date": d("2026-01-12")}
    responses = [r for r in RESPONSES if r["emp_id"] != "E2"]
    responses.append(response("E2", 1, "2026-01-09", 3) | late)
    answers = [a for a in ANSWERS if a["emp_id"] != "E2"]
    answers.append(answer("E2", 1, "2026-01-09", "Q02", 1, "exhausted") | late)
    _write(spark, lakehouse, "silver_survey_responses", responses, SILVER_SURVEY_RESPONSES_SCHEMA)
    _write(spark, lakehouse, "silver_survey_answers", answers, SILVER_SURVEY_ANSWERS_SCHEMA)

    # Reporting: response and answer both count in the cell E2 was in when answering.
    build_hr_enps_analytics.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    rows = {
        (r.department, r.work_mode, r.survey_wave): r
        for r in _gold(spark, lakehouse, "gold_hr_enps_analytics").collect()
    }
    cell = rows[("Data", "Remote", 1)]
    assert (cell.respondent_count, cell.n_q02, cell.avg_q02) == (2, 2, 3.0)
    assert ("Sales", "Remote", 1) not in rows

    monkeypatch.setattr(build_survey_comments, "MIN_COMMENT_GROUP", 1)
    build_survey_comments.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    comment = _gold(spark, lakehouse, "gold_survey_comments").filter("comment_text = 'exhausted'")
    assert [r.department for r in comment.collect()] == ["Data"]

    # Features: not known before the cut-off, so neither the eNPS nor the answer is used.
    build_employee_churn_features.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    features = _gold(spark, lakehouse, "gold_employee_churn_features")
    e2 = features.filter("emp_id = 'E2'").first()
    assert (e2.cutoff_date, e2.responded_wave) == (d("2026-01-10"), False)
    assert (e2.enps_score, e2.q02_score) == (None, None)


def test_churn_features_ignore_data_after_cutoff(spark, lakehouse: Path) -> None:
    cols = [
        c
        for c in build_employee_churn_features.GOLD_EMPLOYEE_CHURN_FEATURES_SCHEMA.fieldNames()
        if c not in ("_gold_updated_at",)
    ]
    build_employee_churn_features.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    before = sorted(_gold(spark, lakehouse, "gold_employee_churn_features").select(*cols).collect())

    # Data dated on/after the cut-off (Jan 11) for E1: a raise from Jan 12, a Jan 11 timesheet.
    later = [r for r in SCD2 if r["emp_id"] != "E1"] + [
        version("E1", "Data", "Remote", 50, "2026-01-01", "2026-01-11"),
        version("E1", "Data", "Remote", 99, "2026-01-12", None),
    ]
    _write(spark, lakehouse, "silver_employees_scd2", later, SILVER_EMPLOYEES_SCD2_SCHEMA)
    _write(
        spark,
        lakehouse,
        "silver_timesheets",
        TIMESHEETS
        + [dict(ts_id="T9", emp_id="E1", project_id="P1", work_date=d("2026-01-11"), hours=9.0)],
        SILVER_TIMESHEETS_SCHEMA,
    )
    build_employee_churn_features.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    after = sorted(_gold(spark, lakehouse, "gold_employee_churn_features").select(*cols).collect())
    assert before == after


def test_churn_waves_are_separate_partitions(spark, lakehouse: Path) -> None:
    build_employee_churn_features.run(spark, "2026-03-05", lakehouse_root=str(lakehouse))
    build_employee_churn_features.run(
        spark, "2026-03-05", lakehouse_root=str(lakehouse), cutoff_wave=2
    )
    build_employee_churn_features.run(spark, "2026-03-05", lakehouse_root=str(lakehouse))  # re-run
    df = _gold(spark, lakehouse, "gold_employee_churn_features")
    per_wave = {r.snapshot_wave: r["count"] for r in df.groupBy("snapshot_wave").count().collect()}
    assert per_wave == {1: 3, 2: 2}  # wave 2 (cut-off Mar 3): E3 already gone
    w2 = df.filter("snapshot_wave = 2 AND emp_id = 'E1'").first()
    assert (w2.cutoff_date, w2.enps_score, w2.q02_score) == (d("2026-03-03"), 9, 2.0)
    assert build_employee_churn_features.run(
        spark, "2026-03-05", lakehouse_root=str(lakehouse), cutoff_wave=7
    ) == {"rows": 0}


def test_hr_attrition_buckets(spark, lakehouse: Path) -> None:
    build_hr_attrition.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    rows = {
        (r.department, r.work_mode, r.compa_ratio_bucket, r.survey_wave): r
        for r in _gold(spark, lakehouse, "gold_hr_attrition").collect()
    }
    # Wave 1 (Jan 9): Data/Mid peers E1 50, E2 60, E3 40 -> median 50.
    assert set(k for k in rows if k[3] == 1) == {
        ("Data", "Remote", "0.90-1.10", 1),  # E1 1.0
        ("Data", "Remote", "above_1.10", 1),  # E2 1.2
        ("Data", "Hybrid", "below_0.90", 1),  # E3 0.8
    }
    e3 = rows[("Data", "Hybrid", "below_0.90", 1)]
    assert (e3.headcount, e3.voluntary_terminations, e3.total_attrition_rate) == (1, 1, 1.0)
    # Wave 2 (Mar 2): E3 and E4 gone.
    assert sum(r.headcount for k, r in rows.items() if k[3] == 2) == 2


def test_survey_comments(spark, lakehouse: Path, monkeypatch) -> None:
    def comments():
        return {
            (r.question_id, r.comment_text): r
            for r in _gold(spark, lakehouse, "gold_survey_comments").collect()
        }

    # Every fixture group has 1 person (< 5): all four filter attributes are suppressed.
    counts = build_survey_comments.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    assert counts == {"rows": 4}  # 2 answer comments + 2 overall comments
    rows = comments()
    exhausted = rows[("Q02", "exhausted")]
    assert (exhausted.department, exhausted.enps_category, exhausted.numeric_score) == (
        None,
        None,
        1,
    )
    assert (exhausted.seniority_level, exhausted.work_mode, exhausted.attributes_suppressed) == (
        None,
        None,
        True,
    )
    cols = set(_gold(spark, lakehouse, "gold_survey_comments").columns)
    assert not {"emp_id", "survey_id", "survey_date"} & cols  # no identifiers or exact dates

    # comment_id is salted per run: not the plain hash of the survey id, and not stable.
    import hashlib

    plain = hashlib.sha256(b"SRV-20260110-1-E2|Q02").hexdigest()
    first_id = exhausted.comment_id
    assert first_id != plain

    monkeypatch.setattr(build_survey_comments, "MIN_COMMENT_GROUP", 1)
    build_survey_comments.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    again = comments()[("Q02", "exhausted")]
    assert (again.department, again.seniority_level, again.work_mode, again.enps_category) == (
        "Sales",
        "Mid",
        "Remote",
        "Detractor",
    )
    assert again.attributes_suppressed is False
    assert again.comment_id != first_id
    overall = comments()[("OVERALL", "great place")]
    assert (overall.department, overall.numeric_score, overall.survey_wave) == ("Data", 10, 1)


GOLD_JOBS = (
    build_hr_enps_analytics,
    build_hr_attrition,
    build_survey_comments,
    build_employee_churn_features,
)


def test_before_first_wave_is_a_no_op(spark, tmp_path: Path) -> None:
    # A daily run on Jan 1-8: employees and timesheets exist, surveys don't (Bronze or Silver).
    root = tmp_path / "lakehouse"
    _write(spark, root, "silver_employees_scd2", SCD2, SILVER_EMPLOYEES_SCD2_SCHEMA)
    _write(spark, root, "silver_timesheets", TIMESHEETS, SILVER_TIMESHEETS_SCHEMA)
    for job in GOLD_JOBS:
        assert job.run(spark, "2026-01-05", lakehouse_root=str(root))["rows"] == 0
    assert not (root / "gold").exists()
    assert not (root / "dq").exists()

    # Bronze has surveys but the Silver job never ran: that is an error, not a no-op.
    spark.createDataFrame([("SRV-1",)], "survey_id string").write.format("delta").save(
        join_path(str(root), "bronze", "employee_surveys")
    )
    for job in GOLD_JOBS:
        with pytest.raises(FileNotFoundError, match="run transform_surveys"):
            job.run(spark, "2026-01-09", lakehouse_root=str(root))


def test_comment_groups_are_suppressed_per_enps_category(spark, lakehouse: Path) -> None:
    # One cell (Data / Mid / Remote, wave 1) with 5 detractors and 1 promoter, plus a cell
    # (Data / Mid / Onsite) with 5 people split 4 detractors + 1 without a valid response.
    remote = [f"R{i}" for i in range(6)]
    onsite = [f"O{i}" for i in range(5)]
    scd2 = [version(e, "Data", "Remote", 50, "2026-01-01", None) for e in remote]
    scd2 += [version(e, "Data", "Onsite", 50, "2026-01-01", None) for e in onsite]
    day = "2026-01-09"
    responses = [response(e, 1, day, 3) for e in remote[:5] + onsite[:4]]
    responses.append(response(remote[5], 1, day, 10, comment="overall R5"))
    answers = [answer(e, 1, day, "Q02", 2, f"text {e}") for e in remote + onsite]
    answers += [answer(e, 1, day, "Q01", s, f"why {e}") for e, s in (("R0", 3), ("R5", 10))]
    _write(spark, lakehouse, "silver_employees_scd2", scd2, SILVER_EMPLOYEES_SCD2_SCHEMA)
    _write(spark, lakehouse, "silver_survey_responses", responses, SILVER_SURVEY_RESPONSES_SCHEMA)
    _write(spark, lakehouse, "silver_survey_answers", answers, SILVER_SURVEY_ANSWERS_SCHEMA)
    build_survey_comments.run(spark, day, lakehouse_root=str(lakehouse))
    got = {
        r.comment_text.split()[1]: (r.department, r.work_mode, r.enps_category)
        for r in _gold(spark, lakehouse, "gold_survey_comments").collect()
    }
    scores = {
        r.comment_text: r.numeric_score
        for r in _gold(spark, lakehouse, "gold_survey_comments").collect()
    }
    assert got["R0"] == ("Data", "Remote", "Detractor")  # 5 people share every filter
    assert got["O0"] == ("Data", None, "Detractor")  # 4 in the cell, 9 in the department
    # The only promoter and the only one without a valid eNPS: 2 people, so no department either.
    assert got["R5"] == got["O4"] == (None, None, None)
    # The eNPS score would give the hidden category away; the other scores stay.
    assert (scores["why R0"], scores["why R5"], scores["overall R5"]) == (3, None, None)
    assert scores["text R5"] == 2


def test_answers_without_a_valid_response_still_count(spark, lakehouse: Path) -> None:
    # Silver quarantines a response with an out-of-range eNPS but keeps its valid answers, so
    # an inner join of answers to responses would lose them. Here E3 has an answer only.
    responses = [r for r in RESPONSES if r["emp_id"] != "E3"]
    answers = [a for a in ANSWERS if a["emp_id"] != "E3"]
    answers.append(answer("E3", 1, "2026-01-09", "Q02", 3, "fine"))
    _write(spark, lakehouse, "silver_survey_responses", responses, SILVER_SURVEY_RESPONSES_SCHEMA)
    _write(spark, lakehouse, "silver_survey_answers", answers, SILVER_SURVEY_ANSWERS_SCHEMA)

    build_hr_enps_analytics.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    cell = (
        _gold(spark, lakehouse, "gold_hr_enps_analytics")
        .filter("department = 'Data' AND work_mode = 'Hybrid' AND survey_wave = 1")
        .first()
    )
    assert (cell.respondent_count, cell.enps_score) == (0, None)
    assert (cell.n_q02, cell.avg_q02) == (1, 3.0)

    build_employee_churn_features.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    e3 = _gold(spark, lakehouse, "gold_employee_churn_features").filter("emp_id = 'E3'").first()
    assert (e3.responded_wave, e3.enps_score, e3.q02_score) == (False, None, 3.0)

    build_survey_comments.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
    fine = _gold(spark, lakehouse, "gold_survey_comments").filter("comment_text = 'fine'")
    assert [r.enps_category for r in fine.collect()] == [None]


def test_rerun_is_idempotent(spark, lakehouse: Path) -> None:
    def snapshot(job):
        job.run(spark, "2026-03-02", lakehouse_root=str(lakehouse))
        df = _gold(spark, lakehouse, job.TABLE_NAME)
        # comment_id is random per run on purpose.
        return sorted(df.drop("_gold_updated_at", "comment_id").collect(), key=str)

    for job in GOLD_JOBS:
        assert snapshot(job) == snapshot(job)
