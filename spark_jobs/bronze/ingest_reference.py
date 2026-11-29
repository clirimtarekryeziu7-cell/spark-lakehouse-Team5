"""Bronze ingestion for the full-load reference datasets `projects` and `survey_questions`.

- `projects/projects.csv` (header, explicit all-string schema).
- `survey_questions/survey_questions.json` (multi-line JSON array of 10 question definitions).

Both are full snapshots, so each run overwrites the Bronze table (idempotent).
Text sources are read as strings with zero lossy casting; Silver applies types.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession

from spark_jobs.common.io import CORRUPT_RECORD_COL, ingest_full_load_file, string_schema
from spark_jobs.common.spark_session import get_lakehouse_root, get_landing_root, get_spark_session

PROJECTS_RAW_SCHEMA = string_schema(
    "project_id", "client_id", "budget_eur", "status", corrupt_record=True
)
SURVEY_QUESTIONS_RAW_SCHEMA = string_schema(
    "question_id", "dimension", "scale_min", "scale_max", "prompt_text", corrupt_record=True
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest `projects` and `survey_questions`; return row counts per Bronze table."""
    landing = get_landing_root(landing_root)
    lakehouse = get_lakehouse_root(lakehouse_root)

    def read_projects(path: str) -> DataFrame:
        return (
            spark.read.option("header", "true")
            .option("enforceSchema", "false")
            .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COL)
            .schema(PROJECTS_RAW_SCHEMA)
            .csv(path)
        )

    def read_questions(path: str) -> DataFrame:
        return (
            spark.read.option("multiLine", "true")
            .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COL)
            .schema(SURVEY_QUESTIONS_RAW_SCHEMA)
            .json(path)
        )

    common = dict(batch_date=batch_date, landing_root=landing, lakehouse_root=lakehouse)
    return {
        "projects": ingest_full_load_file(
            spark, dataset="projects", relative_path="projects.csv", read_fn=read_projects, **common
        ),
        "survey_questions": ingest_full_load_file(
            spark,
            dataset="survey_questions",
            relative_path="survey_questions.json",
            read_fn=read_questions,
            **common,
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest reference datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-reference")
    try:
        counts = run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
        print(f"Bronze reference ingest batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
