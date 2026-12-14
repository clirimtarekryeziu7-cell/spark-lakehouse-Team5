"""Gold mart `gold_survey_comments` for dashboard view 2's filterable comments (owner: Hnin).

Grain: one written comment. Rows come from
- valid `silver_survey_answers` with `has_written_comment` (per question, Q01–Q10), and
- valid `silver_survey_responses` with an `overall_comment` (`question_id = 'OVERALL'`).
Only the latest survey per employee and wave is used, as in the other marts.

Each comment carries the filter attributes the dashboard needs: `survey_wave`, `department`,
`seniority_level`, `work_mode` (employee version valid on the submission date), `dimension`,
`numeric_score` and the response's `enps_category` (NULL if that response was quarantined).

Privacy (comments are free text from identifiable employees):
- no `emp_id`, `survey_id` (embeds the employee number) or exact `survey_date`;
- `comment_id` = SHA-256 of a **random per-run salt** + `survey_id` + `question_id`: unique and
  not reversible (an unsalted hash of a `SRV-<date>-<wave>-<nnnn>` id could be brute-forced in
  seconds). Ids change on every rebuild; nothing should store them;
- small groups: attributes are set to NULL (`attributes_suppressed = true`) until the remaining
  ones cover the comments of at least `MIN_COMMENT_GROUP` (5) people of that wave:
  1. fewer than 5 share department, seniority, work mode and eNPS category -> `seniority_level`
     and `work_mode` become NULL;
  2. fewer than 5 share department and eNPS category -> `enps_category` becomes NULL too;
  3. fewer than 5 in the department are left without a category -> `department` becomes NULL too.
  Where `enps_category` is NULL, the score of Q01 and OVERALL rows is NULL as well: it *is* the
  eNPS score, so it would give the hidden category away.
  Not covered: what the text itself gives away; the other scores, which can be matched with
  small cells of `gold_hr_enps_analytics`; the rows left over after a step, which can belong to
  fewer than 5 people (the 5 include people whose rows still show more attributes); and older
  Delta versions of this table.

Full recompute from Silver, overwrite. Before the first survey wave the job is a no-op.
"""

from __future__ import annotations

import argparse
import logging
import secrets
import uuid

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.checks import check_expected_schema, check_rate, check_unique_key, row_count_record
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.gold.hr_common import (
    MIN_COMMENT_GROUP,
    employees_as_of,
    not_empty_checks,
    one_survey_per_wave,
    surveys_ready,
)

logger = logging.getLogger(__name__)

TABLE_NAME = "gold_survey_comments"
OVERALL = "OVERALL"
ENPS_QUESTIONS = ("Q01", OVERALL)  # rows whose `numeric_score` is the eNPS score itself

GOLD_SURVEY_COMMENTS_SCHEMA = StructType(
    [
        StructField("comment_id", StringType()),
        StructField("survey_wave", IntegerType()),
        StructField("department", StringType()),
        StructField("seniority_level", StringType()),
        StructField("work_mode", StringType()),
        StructField("attributes_suppressed", BooleanType()),
        StructField("question_id", StringType()),
        StructField("dimension", StringType()),
        StructField("numeric_score", IntegerType()),
        StructField("enps_category", StringType()),
        StructField("comment_text", StringType()),
        StructField("_gold_updated_at", TimestampType()),
    ]
)


def collect_comments(responses: DataFrame, answers: DataFrame) -> DataFrame:
    """All written comments (before attaching employee attributes), with `survey_id`/`emp_id`."""
    categories = responses.select("survey_id", "enps_category")
    per_question = (
        answers.filter(F.col("has_written_comment"))
        .select(
            "survey_id",
            "emp_id",
            "survey_wave",
            "survey_date",
            "question_id",
            "dimension",
            "numeric_score",
            F.col("written_answer").alias("comment_text"),
        )
        .join(categories, "survey_id", "left")
    )
    overall = responses.filter(F.col("has_overall_comment")).select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "survey_date",
        F.lit(OVERALL).alias("question_id"),
        F.lit("overall").alias("dimension"),
        F.col("enps_score").alias("numeric_score"),
        F.col("overall_comment").alias("comment_text"),
        "enps_category",
    )
    return per_question.unionByName(overall)


def _people(*keys: str) -> Column:
    """Number of different commenters sharing these attribute values (NULL is its own group)."""
    return F.size(F.collect_set("emp_id").over(Window.partitionBy(*keys)))


def build(responses: DataFrame, answers: DataFrame, scd2: DataFrame, salt: str) -> DataFrame:
    placed = employees_as_of(scd2, collect_comments(responses, answers), "survey_date")
    by_category = ["department", "enps_category", "survey_wave"]
    out = (
        placed.withColumn("_cell", _people(*by_category, "seniority_level", "work_mode"))
        .withColumn("_category", _people(*by_category))
        .withColumn("attributes_suppressed", F.col("_cell") < MIN_COMMENT_GROUP)
        .withColumn("seniority_level", F.expr("IF(attributes_suppressed, NULL, seniority_level)"))
        .withColumn("work_mode", F.expr("IF(attributes_suppressed, NULL, work_mode)"))
        .withColumn(
            "enps_category",
            F.when(F.col("_category") >= MIN_COMMENT_GROUP, F.col("enps_category")),
        )
        .withColumn(
            "numeric_score",
            F.when(
                F.col("enps_category").isNotNull() | ~F.col("question_id").isin(*ENPS_QUESTIONS),
                F.col("numeric_score"),
            ),
        )
        # Counted after step 2: everyone in the department whose category is NULL by now.
        .withColumn("_rest", _people(*by_category))
        .withColumn("department", F.when(F.col("_rest") >= MIN_COMMENT_GROUP, F.col("department")))
        .withColumn(
            "comment_id",
            F.sha2(F.concat_ws("|", F.lit(salt), "survey_id", "question_id"), 256),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )
    return out.select(
        *[F.col(f.name).cast(f.dataType).alias(f.name) for f in GOLD_SURVEY_COMMENTS_SCHEMA.fields]
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_survey_comments`; return row counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    if not surveys_ready(spark, lakehouse, batch_date):
        logger.info(
            "%s batch_date=%s: no survey wave yet; nothing to build.", TABLE_NAME, batch_date
        )
        return {"rows": 0}
    load = lambda *p: spark.read.format("delta").load(join_path(lakehouse, *p))  # noqa: E731

    responses = load("silver", "silver_survey_responses")
    answers = load("silver", "silver_survey_answers")
    scd2 = load("silver", "silver_employees_scd2")
    common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="gold")
    inputs = not_empty_checks(
        {"responses": responses, "answers": answers, "employees": scd2},
        table_name=TABLE_NAME,
        **common,
    )
    responses, answers = one_survey_per_wave(responses, answers)
    salt = secrets.token_hex(16)  # never stored or logged
    gold = build(responses, answers, scd2, salt).cache()
    try:
        rows = gold.count()
        expected = collect_comments(responses, answers).count()
        results = [
            *inputs,
            check_expected_schema(
                gold, GOLD_SURVEY_COMMENTS_SCHEMA, table_name=TABLE_NAME, **common
            ),
            check_not_null(gold, "comment_text", table_name=TABLE_NAME, **common),
            check_unique_key(gold, ["comment_id"], table_name=TABLE_NAME, **common),
            # Every comment of the surveys used must reach Gold (needs an employee version then).
            check_rate(
                abs(expected - rows),
                expected,
                check_name="comment_reconciliation",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            row_count_record(gold, table_name=TABLE_NAME, **common),
        ]
        write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
        enforce_dq_gate(results)
        # Random ids, so sorting by them keeps one person's comments from sitting side by side.
        gold.orderBy("comment_id").write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(join_path(lakehouse, "gold", TABLE_NAME))
        counts = {"rows": rows}
        logger.info("%s batch_date=%s: %s", TABLE_NAME, batch_date, counts)
        return counts
    finally:
        gold.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_survey_comments.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-survey-comments")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"{TABLE_NAME} batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
