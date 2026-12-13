"""Tests for `silver_survey_responses` / `silver_survey_answers`."""

from __future__ import annotations

import json
import shutil
from collections import Counter
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from dq.framework import DQGateFailedError
from spark_jobs.bronze.ingest_crm_surveys import EMPLOYEE_SURVEYS_RAW_SCHEMA
from spark_jobs.bronze.ingest_reference import SURVEY_QUESTIONS_RAW_SCHEMA
from spark_jobs.common.io import add_bronze_metadata, replace_partition, write_full_load
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver import transform_surveys
from spark_jobs.silver.transform_surveys import (
    SILVER_SURVEY_ANSWERS_SCHEMA,
    SILVER_SURVEY_RESPONSES_SCHEMA,
)

W1, W1_NEXT, W1_GAP = "2026-01-09", "2026-01-10", "2026-01-11"
DIMENSIONS = [
    "enps",
    "work_life_balance",
    "compensation_fairness",
    "manager_support",
    "career_growth",
    "role_clarity",
    "team_collaboration",
    "tools_and_processes",
    "leadership_vision",
    "recognition",
]
_DEFAULT = object()


def answers(enps, scores: dict | None = None, written: dict | None = None) -> list[dict]:
    rows = []
    for i, dim in enumerate(DIMENSIONS, start=1):
        qid = f"Q{i:02d}"
        rows.append(
            dict(
                question_id=qid,
                dimension=dim,
                numeric_score=enps if qid == "Q01" else 4,
                written_answer=f"comment {qid}",
            )
        )
    for row in rows:
        row["numeric_score"] = (scores or {}).get(row["question_id"], row["numeric_score"])
        if row["question_id"] in (written or {}):
            row["written_answer"] = written[row["question_id"]]
    return rows


def survey(
    emp: int,
    enps,
    ans,
    submitted="09:00:00",
    day=W1,
    sid_emp=None,
    sid=_DEFAULT,
    submitted_raw=None,
) -> tuple:
    if sid is _DEFAULT:
        sid = f"SRV-{day.replace('-', '')}-1-{(sid_emp or emp):04d}"
    values = dict(
        survey_id=sid,
        emp_id=f"EMP_{emp:04d}",
        submitted_at=submitted_raw or f"{day}T{submitted}Z",
        enps_score=str(enps),
        overall_comment=f"overall {emp}",
        answers=ans if isinstance(ans, str) else json.dumps(ans),
        _corrupt_record=None,
    )
    return tuple(values[f.name] for f in EMPLOYEE_SURVEYS_RAW_SCHEMA.fields)


def s8_answers() -> list[dict]:
    rows = answers(8)
    rows[2]["dimension"] = "wrong_dimension"  # Q03
    rows[9]["question_id"] = "Q99"  # unknown question
    rows.append(dict(rows[1]))  # Q02 twice
    return rows


MALFORMED = tuple(
    "{broken json" if f.name == "_corrupt_record" else None
    for f in EMPLOYEE_SURVEYS_RAW_SCHEMA.fields
)

BATCH = [
    survey(1, 9, answers(9)),
    survey(2, 7, answers(7)),  # exact duplicate pair
    survey(2, 7, answers(7)),
    survey(3, 3, answers(3, scores={"Q04": 11}, written={"Q05": "   ", "Q06": None})),
    survey(4, -1, answers(-1)),  # eNPS below the scale
    survey(5, 6, answers(6), submitted="08:00:00"),  # near duplicate: latest wins
    survey(5, 10, answers(10), submitted="17:30:00"),
    survey(6, 5, "not json"),  # broken answers payload
    survey(7, 5, answers(5), sid_emp=70),  # survey_id says EMP_0070
    survey(8, 8, s8_answers()),
    survey(9, 11, answers(11)),  # eNPS above the scale
    survey(10, "abc", answers(5)),  # eNPS not a number
    survey(11, 5, answers(5), submitted_raw="yesterday"),
    survey(12, 5, answers(5), sid=None),  # no survey_id
    MALFORMED,
    survey(14, 6, answers(6, scores={"Q05": "x"})),  # non-integer answer score
    survey(15, 7, answers(7)[:9]),  # only 9 answers (Q10 missing)
]


def _questions(spark, root: Path, extra: list[tuple] | None = None) -> None:
    scales = {"enps": (0, 10)}
    rows = [
        (f"Q{i:02d}", d, *map(str, scales.get(d, (1, 5))), f"prompt {i}", None)
        for i, d in enumerate(DIMENSIONS, start=1)
    ] + (extra or [])
    df = spark.createDataFrame(rows, SURVEY_QUESTIONS_RAW_SCHEMA)
    write_full_load(add_bronze_metadata(df, W1), join_path(str(root), "bronze", "survey_questions"))


def _surveys(spark, root: Path, day: str, rows: list[tuple]) -> None:
    df = spark.createDataFrame(rows, EMPLOYEE_SURVEYS_RAW_SCHEMA)
    replace_partition(
        spark, add_bronze_metadata(df, day), join_path(str(root), "bronze", "employee_surveys"), day
    )


def _employees(spark, root: Path) -> None:
    """EMP_0001..EMP_0020 exist from the start; EMP_0021 is only hired after W1_NEXT.

    EMP_0019 left on W1_NEXT, but only the later version says so (backdated termination).
    """
    end = "9999-12-31"
    rows = [(f"EMP_{i:04d}", "2026-01-01", end, None) for i in range(1, 21) if i != 19]
    rows += [
        ("EMP_0019", "2026-01-01", W1_NEXT, None),
        ("EMP_0019", W1_GAP, end, W1_NEXT),
        ("EMP_0021", W1_GAP, end, None),
    ]
    df = spark.createDataFrame(
        rows, "emp_id string, start string, end string, left_on string"
    ).selectExpr(
        "emp_id",
        "DATE(start) AS valid_from",
        "DATE(end) AS valid_to",
        "DATE(left_on) AS termination_date",
    )
    write_full_load(df, join_path(str(root), "silver", "silver_employees_scd2"))


@pytest.fixture
def lakehouse(spark, tmp_path: Path) -> Path:
    root = tmp_path / "lakehouse"
    _questions(spark, root)
    _employees(spark, root)
    _surveys(spark, root, W1, BATCH)
    return root


def _run(spark, root: Path, day: str) -> dict:
    return transform_surveys.run(spark, day, lakehouse_root=str(root), run_id=f"srv-{day}")


def _load(spark, root: Path, *parts: str):
    return spark.read.format("delta").load(join_path(str(root), *parts))


def _audit(spark, root: Path, day: str) -> dict:
    rows = _load(spark, root, "dq", "dq_audit_results").filter(
        F.col("batch_date") == F.lit(day).cast("date")
    )
    return {(r.table_name, r.check_name): r for r in rows.collect()}


def test_responses_dedup_categories_and_quarantine(spark, lakehouse: Path) -> None:
    counts = _run(spark, lakehouse, W1)
    assert counts == {
        "raw": 17,
        "responses": 7,  # 1, 2, 3, 5, 8, 14, 15
        "duplicates": 2,
        "responses_quarantined": 8,
        "answers": 93,
        "answers_quarantined": 37,
    }
    resp = {
        r.emp_id: r for r in _load(spark, lakehouse, "silver", "silver_survey_responses").collect()
    }
    assert {k[-2:]: r.enps_category for k, r in resp.items()} == {
        "01": "Promoter",
        "02": "Passive",
        "03": "Detractor",
        "05": "Promoter",  # latest copy (enps 10) kept
        "08": "Passive",
        "14": "Detractor",
        "15": "Passive",
    }
    s5 = resp["EMP_0005"]
    assert (s5.enps_score, s5.submitted_at.strftime("%H:%M")) == (10, "17:30")
    assert (s5.survey_wave, s5.survey_date.isoformat(), s5.answer_count) == (1, W1, 10)

    q = _load(spark, lakehouse, "silver_quarantine", "survey_responses").collect()
    reasons = sorted((r.emp_id or "-", tuple(r.dq_reasons)) for r in q)
    assert reasons == [
        (
            "-",
            (
                "malformed_record",
                "missing_survey_id",
                "missing_emp_id",
                "invalid_submitted_at",
                "invalid_enps_score",
                "invalid_answers",
            ),
        ),
        ("EMP_0002", ("duplicate_survey_id",)),
        ("EMP_0004", ("enps_score_out_of_range",)),
        ("EMP_0005", ("duplicate_survey_id",)),
        ("EMP_0006", ("invalid_answers",)),
        ("EMP_0007", ("survey_id_emp_mismatch",)),
        ("EMP_0009", ("enps_score_out_of_range",)),
        ("EMP_0010", ("invalid_enps_score",)),
        ("EMP_0011", ("invalid_submitted_at",)),
        ("EMP_0012", ("missing_survey_id",)),
    ]


def test_answers_explode_bounds_and_parent_rules(spark, lakehouse: Path) -> None:
    _run(spark, lakehouse, W1)
    valid = _load(spark, lakehouse, "silver", "silver_survey_answers")
    q = _load(spark, lakehouse, "silver_quarantine", "survey_answers").collect()
    assert Counter(tuple(r.dq_reasons) for r in q) == {
        ("score_out_of_range",): 3,  # EMP_0003 Q04=11, EMP_0004 Q01=-1, EMP_0009 Q01=11
        ("duplicate_question_in_response",): 1,
        ("dimension_mismatch",): 1,
        ("unknown_question_id",): 1,
        ("invalid_numeric_score",): 1,  # EMP_0014 Q05 = "x"
        ("invalid_parent_response",): 20,  # EMP_0007 (emp mismatch), EMP_0011 (bad timestamp)
        ("invalid_parent_survey_id", "invalid_parent_response"): 10,  # EMP_0012 (no id)
    }
    per_emp = {r.emp_id: r["count"] for r in valid.groupBy("emp_id").count().collect()}
    # Parents quarantined only for their eNPS value keep their valid answers...
    assert (per_emp["EMP_0004"], per_emp["EMP_0009"], per_emp["EMP_0010"]) == (9, 9, 10)
    # ...parents with identity / format problems don't.
    assert not {"EMP_0007", "EMP_0011", "EMP_0012"} & set(per_emp)

    s3 = {r.question_id: r for r in valid.filter(F.col("emp_id") == "EMP_0003").collect()}
    assert (s3["Q05"].written_answer, s3["Q05"].has_written_comment) == (None, False)
    assert (s3["Q06"].written_answer, s3["Q06"].has_written_comment) == (None, False)
    assert s3["Q02"].has_written_comment is True
    # Every answer carries its survey date, also when the response itself is quarantined.
    assert {r.survey_date.isoformat() for r in valid.collect()} == {W1}
    assert (s3["Q02"].scale_min, s3["Q02"].scale_max, s3["Q02"].dimension) == (
        1,
        5,
        "work_life_balance",
    )


def test_audit_checks(spark, lakehouse: Path) -> None:
    _run(spark, lakehouse, W1)
    checks = _audit(spark, lakehouse, W1)
    errors = sorted(k for k, r in checks.items() if r.severity == "ERROR")
    assert errors == sorted(
        [
            ("silver_survey_answers", "question_catalog_valid"),
            ("silver_survey_responses", "row_reconciliation"),
            ("silver_survey_responses", "expected_schema"),
            ("silver_survey_responses", "not_null_survey_id"),
            ("silver_survey_responses", "unique_survey_id"),
            ("silver_survey_answers", "row_reconciliation"),
            ("silver_survey_answers", "expected_schema"),
            ("silver_survey_answers", "unique_survey_id_question_id"),
        ]
    )
    assert all(checks[k].status == "PASS" for k in errors)

    def got(table, name):
        r = checks[(table, name)]
        return r.status, r.failed_count, r.total_count

    # One table name per table for every check, so the DQ dashboard shows a single row each.
    assert {t for t, _ in checks} == {"silver_survey_responses", "silver_survey_answers"}
    assert got("silver_survey_responses", "duplicate_rate") == ("WARN", 2, 17)
    # All quarantined rows (8 rule violations + 2 duplicate copies) / all 17 Bronze rows.
    assert got("silver_survey_responses", "quarantine_ratio") == ("WARN", 10, 17)
    assert got("silver_survey_answers", "quarantine_ratio") == ("WARN", 37, 130)
    assert got("silver_survey_answers", "missing_written_comments") == ("PASS", 2, 130)
    assert got("silver_survey_responses", "enps_matches_q01") == ("WARN", 1, 12)  # EMP_0010
    assert got("silver_survey_responses", "answer_count_matches_catalog") == ("WARN", 2, 7)
    for name in (
        "survey_wave_contiguous",
        "cross_batch_duplicate_survey_id",
        "one_response_per_emp_per_wave",
        "unknown_emp_id",
        "survey_date_matches_batch",
        "post_termination_survey",
    ):
        assert checks[("silver_survey_responses", name)].status == "PASS"


def test_resubmission_on_another_day_is_flagged(spark, lakehouse: Path) -> None:
    _run(spark, lakehouse, W1)
    again = [
        survey(1, 9, answers(9)),  # same survey_id as on W1
        survey(3, 8, answers(8), day=W1_NEXT),  # new id, but EMP_0003 already answered wave 1
    ]
    _surveys(spark, lakehouse, W1_NEXT, again)
    _run(spark, lakehouse, W1_NEXT)
    checks = _audit(spark, lakehouse, W1_NEXT)
    cross = checks[("silver_survey_responses", "cross_batch_duplicate_survey_id")]
    repeat = checks[("silver_survey_responses", "one_response_per_emp_per_wave")]
    assert (cross.status, cross.failed_count) == ("WARN", 1)
    assert (repeat.status, repeat.failed_count) == ("WARN", 2)


def test_unknown_employee_and_bad_survey_ids_are_quarantined(spark, lakehouse: Path) -> None:
    day = W1_NEXT
    rows = [
        survey(16, 9, answers(9), day=day),
        survey(99, 9, answers(9), day=day),  # no such employee
        survey(99, 9, answers(9), day=day),  # duplicate copy: not counted twice in the WARN
        survey(21, 9, answers(9), day=day),  # employee exists, but only from the next day
        survey(17, 9, answers(9), sid="SRV-2026-1-0017"),  # not SRV-<yyyymmdd>-...
        survey(18, 9, answers(9), sid="SRV-20261399-1-0018"),  # not a calendar date
    ]
    _surveys(spark, lakehouse, day, rows)
    counts = _run(spark, lakehouse, day)
    assert (counts["responses"], counts["answers"]) == (1, 10)  # only EMP_0016

    q = _load(spark, lakehouse, "silver_quarantine", "survey_responses").collect()
    assert sorted((r.emp_id, tuple(r.dq_reasons)) for r in q) == [
        ("EMP_0017", ("invalid_survey_id",)),
        ("EMP_0018", ("invalid_survey_date",)),
        ("EMP_0021", ("unknown_emp_id",)),
        ("EMP_0099", ("duplicate_survey_id", "unknown_emp_id")),
        ("EMP_0099", ("unknown_emp_id",)),
    ]
    # Their answers can't be trusted either.
    answers_q = _load(spark, lakehouse, "silver_quarantine", "survey_answers").collect()
    assert Counter((r.emp_id, tuple(r.dq_reasons)) for r in answers_q) == {
        ("EMP_0017", ("invalid_parent_survey_id", "invalid_parent_response")): 10,
        ("EMP_0018", ("invalid_parent_response",)): 10,
        ("EMP_0021", ("invalid_parent_response",)): 10,
        ("EMP_0099", ("invalid_parent_response",)): 10,
    }
    warn = _audit(spark, lakehouse, day)[("silver_survey_responses", "unknown_emp_id")]
    assert (warn.status, warn.failed_count, warn.total_count) == ("WARN", 2, 5)


def test_date_mismatch_and_post_termination_warn_but_stay(spark, lakehouse: Path) -> None:
    # The day before the termination is fine, and two employee versions don't multiply the row.
    _surveys(spark, lakehouse, W1, [survey(19, 9, answers(9))])
    assert _run(spark, lakehouse, W1)["responses"] == 1
    checks = _audit(spark, lakehouse, W1)
    assert checks[("silver_survey_responses", "post_termination_survey")].status == "PASS"

    rows = [
        survey(19, 9, answers(9), day=W1_NEXT),  # on the termination date, known only later
        survey(16, 9, answers(9), day=W1),  # dated the day before, delivered today
        survey(16, 9, answers(9), day=W1),  # duplicate copy: not counted twice
    ]
    _surveys(spark, lakehouse, W1_NEXT, rows)
    assert _run(spark, lakehouse, W1_NEXT)["responses"] == 2  # both are kept
    checks = _audit(spark, lakehouse, W1_NEXT)
    for name in ("survey_date_matches_batch", "post_termination_survey"):
        r = checks[("silver_survey_responses", name)]
        assert (r.status, r.failed_count, r.total_count) == ("WARN", 1, 2)
    late = _load(spark, lakehouse, "silver", "silver_survey_answers").filter("emp_id = 'EMP_0016'")
    assert {(str(r.survey_date), str(r._batch_date)) for r in late.collect()} == {(W1, W1_NEXT)}


def test_missing_scd2_table_fails_clearly(spark, lakehouse: Path) -> None:
    shutil.rmtree(lakehouse / "silver" / "silver_employees_scd2")
    with pytest.raises(FileNotFoundError, match="transform_employees_scd2"):
        _run(spark, lakehouse, W1)


def test_broken_question_catalog_fails_the_gate(spark, lakehouse: Path) -> None:
    _questions(spark, lakehouse, extra=[("Q01", "enps", "0", "ten", "dup", None)])
    with pytest.raises(DQGateFailedError, match="question_catalog_valid"):
        _run(spark, lakehouse, W1)
    answers_path = join_path(str(lakehouse), "silver", "silver_survey_answers")
    assert not Path(answers_path).exists()  # nothing published


def test_empty_question_catalog_fails_the_gate(spark, lakehouse: Path) -> None:
    _run(spark, lakehouse, W1)
    empty = spark.createDataFrame([], SURVEY_QUESTIONS_RAW_SCHEMA)
    path = join_path(str(lakehouse), "bronze", "survey_questions")
    write_full_load(add_bronze_metadata(empty, W1), path)
    with pytest.raises(DQGateFailedError, match="question_catalog_valid"):
        _run(spark, lakehouse, W1)
    # The answers published before are still there.
    assert _load(spark, lakehouse, "silver", "silver_survey_answers").count() == 93


def test_wave_gap_and_non_wave_day(spark, lakehouse: Path) -> None:
    _run(spark, lakehouse, W1)
    # A date inside the wave with no file: partition empty, nothing breaks.
    assert _run(spark, lakehouse, W1_NEXT)["raw"] == 0
    _surveys(spark, lakehouse, W1_GAP, [survey(20, 9, answers(9), day=W1_GAP)])
    _run(spark, lakehouse, W1_GAP)
    gap = _audit(spark, lakehouse, W1_GAP)[("silver_survey_responses", "survey_wave_contiguous")]
    assert (gap.status, gap.failed_count) == ("WARN", 1)  # Jan 10 missing inside wave 1


def test_rerun_is_idempotent(spark, lakehouse: Path) -> None:
    first = _run(spark, lakehouse, W1)
    again = _run(spark, lakehouse, W1)
    assert first == again
    assert _load(spark, lakehouse, "silver", "silver_survey_answers").count() == 93
    assert _load(spark, lakehouse, "silver_quarantine", "survey_answers").count() == 37
    assert _load(spark, lakehouse, "silver_quarantine", "survey_responses").count() == 10


def test_output_schemas(spark, lakehouse: Path) -> None:
    _run(spark, lakehouse, W1)
    for table, schema in (
        ("silver_survey_responses", SILVER_SURVEY_RESPONSES_SCHEMA),
        ("silver_survey_answers", SILVER_SURVEY_ANSWERS_SCHEMA),
    ):
        df = _load(spark, lakehouse, "silver", table)
        assert {f.name: f.dataType for f in df.schema.fields} == {
            f.name: f.dataType for f in schema.fields
        }


def test_before_first_wave_is_a_no_op(spark, tmp_path: Path) -> None:
    counts = transform_surveys.run(spark, "2026-01-02", lakehouse_root=str(tmp_path / "lh"))
    assert set(counts.values()) == {0}
