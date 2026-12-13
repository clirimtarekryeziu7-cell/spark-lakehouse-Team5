"""Silver eNPS survey build: `silver_survey_responses` + `silver_survey_answers` (owner: Hnin).

Per `batch_date` (no `survey_id` spans two daily batches in the 200 days, see
`docs/qa_verification.md` §2). Non-wave dates have no Bronze rows: the run clears that date's
partitions and writes only the audit rows.

**Responses** (`silver/silver_survey_responses`, quarantine `silver_quarantine/survey_responses`)
1. Dedup by `survey_id`: valid copy first, latest `submitted_at`, then a whole-row hash. Extra
   copies are quarantined as `duplicate_survey_id` (plus any rule they also break).
2. Rules: `malformed_record`, `missing_survey_id`, `invalid_survey_id` (not
   `SRV-<yyyymmdd>-<wave>-<nnnn>`), `missing_emp_id`, `unknown_emp_id` (no
   `silver_employees_scd2` version covers the survey date), `survey_id_emp_mismatch`,
   `invalid_survey_date` (not a calendar date), `invalid_submitted_at`, `invalid_enps_score`
   (not an integer), `enps_score_out_of_range`
   (outside the Q01 scale 0-10), `invalid_answers` (JSON not parseable / empty).
3. Derived: `survey_wave` and `survey_date` from `survey_id`, `enps_category`
   (Promoter 9-10, Passive 7-8, Detractor 0-6), `has_overall_comment`, `answer_count`.

**Answers** (`silver/silver_survey_answers`, quarantine `silver_quarantine/survey_answers`)
4. `posexplode` the answers of every kept response copy. If the parent was quarantined only
   for its eNPS value (`enps_score_out_of_range` / `invalid_enps_score`), its answers stay
   usable, so valid driver scores are not lost; Gold computes eNPS from valid responses only.
   Any other parent problem marks all its answers `invalid_parent_response`.
5. Join `bronze/survey_questions` (validated first: `question_catalog_valid` ERROR); rules:
   `invalid_parent_survey_id`, `invalid_parent_response`, `unknown_question_id`,
   `dimension_mismatch`,
   `invalid_numeric_score`, `score_out_of_range` (outside `[scale_min, scale_max]`),
   `duplicate_question_in_response`. Blank / NULL `written_answer` is not an error: it becomes
   NULL with `has_written_comment = false`. Each answer carries the parent's `survey_date`.

DQ (`dq_audit_results`): ERROR before any write — question catalog valid, row reconciliation
(Bronze = Silver + quarantine, for responses and answers), expected schema, not-null / unique
keys. WARN — duplicate rate (> 5%), quarantine ratios (> 8%), missing written comments (> 5%),
`enps_score` vs Q01 mismatch (> 0), answer count vs catalog size (> 0), survey-wave date
contiguity (> 0 gaps), `survey_id` already in another batch (> 0), more than one response per
employee per wave (> 0), unknown employees (> 0), `survey_id` date different from the batch date
(> 0), surveys on or after the employee's termination date (> 0; kept). `row_count` INFO for both
tables.

Requires `silver_employees_scd2` first. (DAG wiring is still to do: Phase 5.)

Quarantine rows hold the Bronze values after trimming (blank -> NULL); the raw row stays in
Bronze. Before the first wave (no Bronze table yet) the run is a no-op and writes no audit rows.
"""

from __future__ import annotations

import argparse
import logging
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.checks import (
    check_expected_schema,
    check_quarantine_ratio,
    check_rate,
    check_unique_key,
    row_count_record,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import (
    BATCH_DATE_COL,
    CORRUPT_RECORD_COL,
    partition_predicate,
    replace_partition,
    validate_batch_date,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

logger = logging.getLogger(__name__)

RESPONSES_TABLE = "silver_survey_responses"
ANSWERS_TABLE = "silver_survey_answers"
QUARANTINE_RATIO_MAX = 0.08
DUPLICATE_RATE_MAX = 0.05
MISSING_COMMENT_RATE_MAX = 0.05
ENPS_MIN, ENPS_MAX = 0, 10

SURVEY_ID_PATTERN = r"^SRV-(\d{8})-(\d+)-(\d+)$"
# A response quarantined only for these reasons still has trustworthy answers.
ANSWER_SAFE_PARENT_RULES = ("enps_score_out_of_range", "invalid_enps_score")
_INT = r"^-?\d+$"
_ISO_UTC = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"

ANSWERS_JSON_SCHEMA = (
    "array<struct<question_id:string,dimension:string,numeric_score:string,written_answer:string>>"
)

SILVER_SURVEY_RESPONSES_SCHEMA = StructType(
    [
        StructField("survey_id", StringType()),
        StructField("emp_id", StringType()),
        StructField("survey_wave", IntegerType()),
        StructField("survey_date", DateType()),
        StructField("submitted_at", TimestampType()),
        StructField("enps_score", IntegerType()),
        StructField("enps_category", StringType()),
        StructField("overall_comment", StringType()),
        StructField("has_overall_comment", BooleanType()),
        StructField("answer_count", IntegerType()),
        StructField(BATCH_DATE_COL, DateType()),
        StructField("_source_file", StringType()),
        StructField("_ingested_at", TimestampType()),
        StructField("_silver_updated_at", TimestampType()),
    ]
)

SILVER_SURVEY_ANSWERS_SCHEMA = StructType(
    [
        StructField("survey_id", StringType()),
        StructField("emp_id", StringType()),
        StructField("survey_wave", IntegerType()),
        # Copied from the response, so consumers can place an answer in time without a join.
        StructField("survey_date", DateType()),
        StructField("question_id", StringType()),
        StructField("dimension", StringType()),
        StructField("numeric_score", IntegerType()),
        StructField("scale_min", IntegerType()),
        StructField("scale_max", IntegerType()),
        StructField("written_answer", StringType()),
        StructField("has_written_comment", BooleanType()),
        StructField(BATCH_DATE_COL, DateType()),
        StructField("_silver_updated_at", TimestampType()),
    ]
)

ANSWERS_QUARANTINE_COLS = (
    "survey_id",
    "emp_id",
    "answer_position",
    "question_id",
    "dimension",
    "numeric_score_raw",
    "written_answer",
    BATCH_DATE_COL,
    "dq_reasons",
)


def _clean_str(col: Column) -> Column:
    trimmed = F.trim(col)
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _to_int(col: Column) -> Column:
    return F.when(col.rlike(_INT), col.cast("int"))


def enps_category(score: Column) -> Column:
    return (
        F.when(score.between(9, 10), "Promoter")
        .when(score.between(7, 8), "Passive")
        .when(score.between(0, 6), "Detractor")
    )


def evaluate_responses(batch_df: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Type, validate and dedup Bronze survey submissions; one output row per input row."""
    has_corrupt = CORRUPT_RECORD_COL in batch_df.columns
    # Whole-row hash over the *raw* Bronze values (minus the per-run `_ingested_at`): the final,
    # unique dedup tie-breaker, so copies differing only in whitespace still order stably.
    df = batch_df.withColumn(
        "_row_hash",
        F.sha2(F.to_json(F.struct(*[c for c in batch_df.columns if c != "_ingested_at"])), 256),
    )
    for c in ("survey_id", "emp_id", "submitted_at", "enps_score", "overall_comment"):
        df = df.withColumn(c, _clean_str(F.col(c)))

    sid = F.col("survey_id")
    typed = (
        df.withColumn("_sid_ok", sid.rlike(SURVEY_ID_PATTERN))
        .withColumn(
            "_survey_date",
            F.when(
                F.col("_sid_ok"), F.to_date(F.regexp_extract(sid, SURVEY_ID_PATTERN, 1), "yyyyMMdd")
            ),
        )
        .withColumn(
            "_survey_wave",
            F.when(F.col("_sid_ok"), F.regexp_extract(sid, SURVEY_ID_PATTERN, 2).cast("int")),
        )
        .withColumn(
            "_sid_emp_suffix",
            F.when(F.col("_sid_ok"), F.regexp_extract(sid, SURVEY_ID_PATTERN, 3)),
        )
        .withColumn(
            "_submitted_at",
            # ISO-8601 with `Z`: the cast honours the UTC designator (a format pattern with a
            # literal 'Z' would read the value in the session time zone instead).
            F.when(F.col("submitted_at").rlike(_ISO_UTC), F.col("submitted_at").cast("timestamp")),
        )
        .withColumn("_enps", _to_int(F.col("enps_score")))
        .withColumn("_answers", F.from_json(F.col("answers"), ANSWERS_JSON_SCHEMA))
    )

    # Does an employee version cover the survey date? Same point-in-time rule as timesheets.
    # Distinct (employee, date) pairs, so the join can't multiply rows.
    versions = employees_scd2.select(
        F.col("emp_id").alias("_v_emp_id"),
        F.col("valid_from").alias("_v_from"),
        F.col("valid_to").alias("_v_to"),
    )
    covered = (
        typed.select("emp_id", "_survey_date")
        .distinct()
        .join(
            versions,
            (F.col("emp_id") == F.col("_v_emp_id"))
            & F.col("_survey_date").between(F.col("_v_from"), F.col("_v_to")),
        )
        .select("emp_id", "_survey_date", F.lit(True).alias("_has_version"))
        .distinct()
    )
    typed = typed.join(covered, ["emp_id", "_survey_date"], "left")
    # Earliest termination known for the employee, as in timesheets (only a WARN here).
    left_on = employees_scd2.groupBy("emp_id").agg(F.min("termination_date").alias("_left_on"))
    typed = typed.join(left_on, "emp_id", "left")

    corrupt = F.col(CORRUPT_RECORD_COL).isNotNull() if has_corrupt else F.lit(False)
    rules = F.array(
        F.when(corrupt, F.lit("malformed_record")),
        F.when(sid.isNull(), F.lit("missing_survey_id")),
        F.when(sid.isNotNull() & ~F.col("_sid_ok"), F.lit("invalid_survey_id")),
        # Well-formed id but not a real calendar date (e.g. SRV-20261399-...).
        F.when(F.col("_sid_ok") & F.col("_survey_date").isNull(), F.lit("invalid_survey_date")),
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        # Without a survey date there is nothing to look up; that row is quarantined anyway.
        F.when(
            F.col("emp_id").isNotNull()
            & F.col("_survey_date").isNotNull()
            & F.col("_has_version").isNull(),
            F.lit("unknown_emp_id"),
        ),
        F.when(
            F.col("_sid_ok")
            & F.col("emp_id").isNotNull()
            & ~F.col("emp_id").endswith(F.concat(F.lit("_"), F.col("_sid_emp_suffix"))),
            F.lit("survey_id_emp_mismatch"),
        ),
        F.when(F.col("_submitted_at").isNull(), F.lit("invalid_submitted_at")),
        F.when(F.col("_enps").isNull(), F.lit("invalid_enps_score")),
        F.when(
            F.col("_enps").isNotNull() & ~F.col("_enps").between(ENPS_MIN, ENPS_MAX),
            F.lit("enps_score_out_of_range"),
        ),
        F.when(F.col("_answers").isNull() | (F.size("_answers") < 1), F.lit("invalid_answers")),
    )
    ruled = typed.withColumn("_rules", F.filter(rules, lambda r: r.isNotNull()))

    key = F.coalesce(sid, F.concat(F.lit("<null>"), F.col("_row_hash")))
    order = Window.partitionBy(key).orderBy(
        F.when(F.size("_rules") == 0, 0).otherwise(1),
        F.col("_submitted_at").desc_nulls_last(),
        F.col("_row_hash"),
    )
    ranked = ruled.withColumn("_dup_rank", F.row_number().over(order))
    # `_rules` (response rules without the duplicate flag) is kept for `evaluate_answers`.
    return ranked.withColumn(
        "dq_reasons",
        F.when(
            F.col("_dup_rank") > 1, F.concat(F.array(F.lit("duplicate_survey_id")), F.col("_rules"))
        ).otherwise(F.col("_rules")),
    )


def build_responses(evaluated: DataFrame) -> DataFrame:
    """Valid response rows in the Silver schema."""
    return evaluated.filter(F.size("dq_reasons") == 0).select(
        "survey_id",
        "emp_id",
        F.col("_survey_wave").alias("survey_wave"),
        F.col("_survey_date").alias("survey_date"),
        F.col("_submitted_at").alias("submitted_at"),
        F.col("_enps").alias("enps_score"),
        enps_category(F.col("_enps")).alias("enps_category"),
        "overall_comment",
        F.col("overall_comment").isNotNull().alias("has_overall_comment"),
        F.size("_answers").cast("int").alias("answer_count"),
        BATCH_DATE_COL,
        "_source_file",
        "_ingested_at",
        F.current_timestamp().alias("_silver_updated_at"),
    )


def evaluate_answers(evaluated: DataFrame, questions: DataFrame) -> DataFrame:
    """Explode the answers of each kept response copy and validate them against the catalog."""
    kept = evaluated.filter((F.col("_dup_rank") == 1) & F.col("_answers").isNotNull())
    # Answers stay usable only if the parent failed *just* the eNPS value itself; any identity
    # or format problem (emp mismatch, bad timestamp, malformed record...) taints its answers.
    parent_ok = F.size(
        F.array_except(F.col("_rules"), F.array(*[F.lit(r) for r in ANSWER_SAFE_PARENT_RULES]))
    ) == F.lit(0)
    exploded = kept.select(
        "survey_id",
        "emp_id",
        F.col("_survey_wave").alias("survey_wave"),
        F.col("_survey_date").alias("survey_date"),
        BATCH_DATE_COL,
        parent_ok.alias("_parent_ok"),
        F.posexplode("_answers").alias("answer_position", "_a"),
    ).select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "survey_date",
        BATCH_DATE_COL,
        "_parent_ok",
        "answer_position",
        _clean_str(F.col("_a.question_id")).alias("question_id"),
        _clean_str(F.col("_a.dimension")).alias("dimension"),
        _clean_str(F.col("_a.numeric_score")).alias("numeric_score_raw"),
        _clean_str(F.col("_a.written_answer")).alias("written_answer"),
    )

    # The catalog is validated by `catalog_problems` (ERROR) before anything is written, so
    # here it has unique ids and integer scales.
    catalog = typed_catalog(questions).select(
        F.col("question_id").alias("_q_id"),
        F.col("dimension").alias("_q_dimension"),
        "scale_min",
        "scale_max",
    )

    joined = exploded.join(
        F.broadcast(catalog), F.col("question_id") == F.col("_q_id"), "left"
    ).withColumn("numeric_score", _to_int(F.col("numeric_score_raw")))

    per_question = Window.partitionBy("survey_id", "question_id").orderBy("answer_position")
    score = F.col("numeric_score")
    rules = F.array(
        # The parent response has no usable key: its answers can't be linked to anything.
        F.when(
            F.col("survey_id").isNull() | ~F.col("survey_id").rlike(SURVEY_ID_PATTERN),
            F.lit("invalid_parent_survey_id"),
        ),
        F.when(~F.col("_parent_ok"), F.lit("invalid_parent_response")),
        F.when(F.col("_q_id").isNull(), F.lit("unknown_question_id")),
        F.when(
            F.col("_q_id").isNotNull()
            & ~F.coalesce(F.col("dimension") == F.col("_q_dimension"), F.lit(False)),
            F.lit("dimension_mismatch"),
        ),
        F.when(score.isNull(), F.lit("invalid_numeric_score")),
        F.when(
            score.isNotNull()
            & F.col("scale_min").isNotNull()
            & ~score.between(F.col("scale_min"), F.col("scale_max")),
            F.lit("score_out_of_range"),
        ),
        F.when(
            F.col("question_id").isNotNull() & (F.row_number().over(per_question) > 1),
            F.lit("duplicate_question_in_response"),
        ),
    )
    return (
        joined.withColumn("dq_reasons", F.filter(rules, lambda r: r.isNotNull()))
        .withColumn("has_written_comment", F.col("written_answer").isNotNull())
        .drop("_q_id", "_q_dimension", "_parent_ok")
    )


def typed_catalog(questions: DataFrame) -> DataFrame:
    """`bronze/survey_questions` with trimmed ids and integer scales (NULL if unparseable)."""
    return questions.select(
        _clean_str(F.col("question_id")).alias("question_id"),
        _clean_str(F.col("dimension")).alias("dimension"),
        _to_int(F.trim("scale_min")).alias("scale_min"),
        _to_int(F.trim("scale_max")).alias("scale_max"),
    )


def catalog_problems(questions: DataFrame) -> tuple[int, int]:
    """(bad rows, total rows) of the question catalog; an empty catalog counts as 1 problem.

    Bad = NULL / duplicated `question_id`, NULL `dimension`, non-integer or NULL scales, or
    `scale_min > scale_max`. Any problem would silently quarantine or mis-validate answers.
    """
    typed = typed_catalog(questions)
    total = typed.count()
    if total == 0:
        return 1, 0
    per_id = Window.partitionBy("question_id")
    bad = (
        typed.withColumn("_n", F.count(F.lit(1)).over(per_id))
        .filter(
            F.col("question_id").isNull()
            | (F.col("_n") > 1)
            | F.col("dimension").isNull()
            | F.col("scale_min").isNull()
            | F.col("scale_max").isNull()
            | (F.col("scale_min") > F.col("scale_max"))
        )
        .count()
    )
    return bad, total


def build_answers(answers: DataFrame) -> DataFrame:
    return (
        answers.filter(F.size("dq_reasons") == 0)
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(*[f.name for f in SILVER_SURVEY_ANSWERS_SCHEMA.fields])
    )


def _wave_gap_count(responses_all: DataFrame) -> int:
    """Days missing inside each wave's [first, last] survey_date range (0 = contiguous)."""
    per_wave = responses_all.groupBy("survey_wave").agg(
        F.countDistinct("survey_date").alias("_days"),
        (F.datediff(F.max("survey_date"), F.min("survey_date")) + 1).alias("_span"),
    )
    gaps = per_wave.agg(F.coalesce(F.sum(F.col("_span") - F.col("_days")), F.lit(0))).first()[0]
    return int(gaps or 0)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build one `_batch_date` of the survey response / answer tables; return row counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(lakehouse, "bronze", "employee_surveys")
    questions_path = join_path(lakehouse, "bronze", "survey_questions")
    scd2_path = join_path(lakehouse, "silver", "silver_employees_scd2")
    responses_path = join_path(lakehouse, "silver", RESPONSES_TABLE)
    answers_path = join_path(lakehouse, "silver", ANSWERS_TABLE)
    q_responses_path = join_path(lakehouse, "silver_quarantine", "survey_responses")
    q_answers_path = join_path(lakehouse, "silver_quarantine", "survey_answers")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    zeros = {
        "raw": 0,
        "responses": 0,
        "duplicates": 0,
        "responses_quarantined": 0,
        "answers": 0,
        "answers_quarantined": 0,
    }
    if not DeltaTable.isDeltaTable(spark, bronze_path):
        logger.info("No bronze/employee_surveys yet (before the first wave); nothing to do.")
        return zeros
    if not DeltaTable.isDeltaTable(spark, scd2_path):
        raise FileNotFoundError(
            f"{scd2_path} not found: run transform_employees_scd2 before transform_surveys."
        )

    batch = spark.read.format("delta").load(bronze_path).where(partition_predicate(batch_date))
    raw_count = batch.count()
    questions = spark.read.format("delta").load(questions_path)
    catalog_bad, catalog_total = catalog_problems(questions)
    catalog_size = typed_catalog(questions).select("question_id").distinct().count()
    evaluated = evaluate_responses(batch, spark.read.format("delta").load(scd2_path)).cache()
    answers_eval = evaluate_answers(evaluated, questions).cache()
    try:
        responses = build_responses(evaluated)
        answers = build_answers(answers_eval)
        is_dup = F.array_contains("dq_reasons", "duplicate_survey_id")
        resp_quarantine = evaluated.filter(F.size("dq_reasons") > 0).select(
            *batch.columns, "dq_reasons"
        )
        ans_quarantine = answers_eval.filter(F.size("dq_reasons") > 0).select(
            *ANSWERS_QUARANTINE_COLS
        )

        response_count = responses.count()
        resp_quarantine_count = resp_quarantine.count()
        duplicate_count = evaluated.filter(is_dup).count()
        resp_invalid = resp_quarantine_count - duplicate_count
        unknown_employees = evaluated.filter(
            ~is_dup & F.array_contains("dq_reasons", "unknown_emp_id")
        ).count()
        date_mismatch = evaluated.filter(
            ~is_dup & (F.col("_survey_date") != F.col(BATCH_DATE_COL))
        ).count()
        post_termination = evaluated.filter(
            ~is_dup & (F.col("_survey_date") >= F.col("_left_on"))
        ).count()
        # Answers that should come out: every element of every kept copy's answers array.
        expected_answers = int(
            evaluated.filter((F.col("_dup_rank") == 1) & F.col("_answers").isNotNull())
            .agg(F.coalesce(F.sum(F.size("_answers")), F.lit(0)))
            .first()[0]
        )
        answer_count = answers.count()
        ans_quarantine_count = ans_quarantine.count()
        answers_out = answer_count + ans_quarantine_count
        blank_comments = answers_eval.filter(~F.col("has_written_comment")).count()

        # eNPS vs Q01, per kept response that has a key and answers. A missing Q01 counts too.
        kept_with_answers = evaluated.filter(
            (F.col("_dup_rank") == 1)
            & F.col("survey_id").isNotNull()
            & F.col("_answers").isNotNull()
        )
        q01 = answers_eval.filter(F.col("question_id") == "Q01").select(
            "survey_id", F.col("numeric_score").alias("_q01")
        )
        q01_mismatch = (
            kept_with_answers.select("survey_id", "_enps")
            .join(q01, "survey_id", "left")
            .filter(~F.col("_enps").eqNullSafe(F.col("_q01")))
            .count()
        )
        incomplete_answers = responses.filter(F.col("answer_count") != catalog_size).count()

        # Checks against the other Silver batches (this batch replaces its own partition).
        current = responses.select("survey_id", "emp_id", "survey_wave", "survey_date")
        others = None
        if DeltaTable.isDeltaTable(spark, responses_path):
            others = (
                spark.read.format("delta")
                .load(responses_path)
                .where(f"NOT ({partition_predicate(batch_date)})")
                .select("survey_id", "emp_id", "survey_wave", "survey_date")
            )
        all_responses = current if others is None else current.unionByName(others)
        wave_gaps = _wave_gap_count(all_responses)
        cross_batch = (
            0 if others is None else current.join(others, "survey_id", "left_semi").count()
        )
        # One response per employee per wave (Gold `respondent_count`, churn `emp_id` grain).
        repeat_respondents = (
            current.select("emp_id", "survey_wave")
            .join(all_responses.groupBy("emp_id", "survey_wave").count(), ["emp_id", "survey_wave"])
            .filter(F.col("count") > 1)
            .count()
        )

        common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="silver")
        results = [
            check_rate(
                catalog_bad,
                max(catalog_total, 1),  # check_rate passes when the total is 0
                check_name="question_catalog_valid",
                severity="ERROR",
                table_name=ANSWERS_TABLE,
                **common,
            ),
            # Reconciled from the frames that get written: Bronze = Silver + quarantine.
            check_rate(
                abs(raw_count - response_count - resp_quarantine_count),
                raw_count,
                check_name="row_reconciliation",
                severity="ERROR",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_expected_schema(
                responses, SILVER_SURVEY_RESPONSES_SCHEMA, table_name=RESPONSES_TABLE, **common
            ),
            check_not_null(responses, "survey_id", table_name=RESPONSES_TABLE, **common),
            check_unique_key(responses, ["survey_id"], table_name=RESPONSES_TABLE, **common),
            row_count_record(responses, table_name=RESPONSES_TABLE, **common),
            check_rate(
                abs(expected_answers - answers_out),
                expected_answers,
                check_name="row_reconciliation",
                severity="ERROR",
                table_name=ANSWERS_TABLE,
                **common,
            ),
            check_expected_schema(
                answers, SILVER_SURVEY_ANSWERS_SCHEMA, table_name=ANSWERS_TABLE, **common
            ),
            check_unique_key(
                answers, ["survey_id", "question_id"], table_name=ANSWERS_TABLE, **common
            ),
            row_count_record(answers, table_name=ANSWERS_TABLE, **common),
            check_rate(
                duplicate_count,
                raw_count,
                check_name="duplicate_rate",
                max_ratio=DUPLICATE_RATE_MAX,
                table_name=RESPONSES_TABLE,
                **common,
            ),
            # All quarantined rows / batch rows (team definition, architecture §6); duplicate
            # copies also get their own `duplicate_rate` check above.
            check_quarantine_ratio(
                response_count,
                resp_quarantine_count,
                max_ratio=QUARANTINE_RATIO_MAX,
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_quarantine_ratio(
                answer_count,
                ans_quarantine_count,
                max_ratio=QUARANTINE_RATIO_MAX,
                table_name=ANSWERS_TABLE,
                **common,
            ),
            check_rate(
                blank_comments,
                answers_out,
                check_name="missing_written_comments",
                max_ratio=MISSING_COMMENT_RATE_MAX,
                table_name=ANSWERS_TABLE,
                **common,
            ),
            check_rate(
                q01_mismatch,
                kept_with_answers.count(),
                check_name="enps_matches_q01",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_rate(
                incomplete_answers,
                response_count,
                check_name="answer_count_matches_catalog",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_rate(
                wave_gaps,
                max(response_count, 1),
                check_name="survey_wave_contiguous",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_rate(
                cross_batch,
                response_count,
                check_name="cross_batch_duplicate_survey_id",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_rate(
                repeat_respondents,
                response_count,
                check_name="one_response_per_emp_per_wave",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_rate(
                unknown_employees,
                raw_count - duplicate_count,
                check_name="unknown_emp_id",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_rate(
                date_mismatch,
                raw_count - duplicate_count,
                check_name="survey_date_matches_batch",
                table_name=RESPONSES_TABLE,
                **common,
            ),
            check_rate(
                post_termination,
                raw_count - duplicate_count,
                check_name="post_termination_survey",
                table_name=RESPONSES_TABLE,
                **common,
            ),
        ]
        write_audit_results(spark, results, audit_path)
        enforce_dq_gate(results)  # raises before any partition is replaced

        replace_partition(spark, resp_quarantine, q_responses_path, batch_date)
        replace_partition(spark, ans_quarantine, q_answers_path, batch_date)
        replace_partition(spark, responses, responses_path, batch_date)
        replace_partition(spark, answers, answers_path, batch_date)
        counts = {
            "raw": raw_count,
            "responses": response_count,
            "duplicates": duplicate_count,
            "responses_quarantined": resp_invalid,
            "answers": answer_count,
            "answers_quarantined": ans_quarantine_count,
        }
        logger.info("silver surveys batch_date=%s: %s", batch_date, counts)
        return counts
    finally:
        answers_eval.unpersist()
        evaluated.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build silver_survey_responses and silver_survey_answers."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-surveys")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"silver surveys batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
