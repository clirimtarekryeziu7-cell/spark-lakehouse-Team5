"""Bronze ingestion for `crm_events` and `employee_surveys` (daily JSONL batches).

- `crm_events/date=<batch_date>/part-000.jsonl` — the polymorphic `payload` object is declared as a
  string, so Spark stores its raw JSON text untouched (no event-type-specific fields dropped).
- `employee_surveys/date=<batch_date>/part-000.jsonl` — the `answers` array is likewise stored
  as raw JSON text; Silver parses it with `from_json`. Pulse surveys only drop on survey-wave
  dates, so a missing file on other dates is skipped (not an error).

All scalar fields are read as strings (zero lossy casts) and malformed lines are kept in
`_corrupt_record`. Both tables are partitioned by `_batch_date`; a run replaces only that partition.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from spark_jobs.common.io import CORRUPT_RECORD_COL, ingest_daily_file, string_schema
from spark_jobs.common.spark_session import get_lakehouse_root, get_landing_root, get_spark_session

CRM_EVENTS_RAW_SCHEMA = string_schema(
    "event_id", "client_id", "event_type", "timestamp", "payload", corrupt_record=True
)
EMPLOYEE_SURVEYS_RAW_SCHEMA = string_schema(
    "survey_id",
    "emp_id",
    "submitted_at",
    "enps_score",
    "overall_comment",
    "answers",
    corrupt_record=True,
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest `crm_events` and `employee_surveys` for `batch_date`; return row counts per table."""
    landing = get_landing_root(landing_root)
    lakehouse = get_lakehouse_root(lakehouse_root)

    def read_jsonl(schema: StructType):
        def _read(path: str) -> DataFrame:
            return (
                spark.read.option("columnNameOfCorruptRecord", CORRUPT_RECORD_COL)
                .schema(schema)
                .json(path)
            )

        return _read

    common = dict(batch_date=batch_date, landing_root=landing, lakehouse_root=lakehouse)
    return {
        "crm_events": ingest_daily_file(
            spark,
            dataset="crm_events",
            filename="part-000.jsonl",
            read_fn=read_jsonl(CRM_EVENTS_RAW_SCHEMA),
            **common,
        ),
        "employee_surveys": ingest_daily_file(
            spark,
            dataset="employee_surveys",
            filename="part-000.jsonl",
            read_fn=read_jsonl(EMPLOYEE_SURVEYS_RAW_SCHEMA),
            required=False,  # only on survey-wave dates
            **common,
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest CRM & Survey datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-crm-surveys")
    try:
        counts = run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
        print(f"Bronze CRM & surveys ingest batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
