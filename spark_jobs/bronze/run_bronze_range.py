"""Run all Bronze ingestion jobs (+ the Bronze DQ gate) over a date range in one SparkSession.

Convenience for local verification and manual backfills; Airflow runs the per-domain jobs
individually. Each date is processed exactly as a single daily run would (idempotent).

    spark-submit spark_jobs/bronze/run_bronze_range.py --start-date 2026-01-01 --end-date 2026-01-14
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta

from spark_jobs.bronze import (
    dq_bronze_gate,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.spark_session import get_spark_session


def daterange(start: str, end: str) -> list[str]:
    s, e = date.fromisoformat(start), date.fromisoformat(end)
    return [(s + timedelta(days=i)).isoformat() for i in range((e - s).days + 1)]


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Bronze ingestion over a date range.")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--landing-root", default=None)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--skip-dq", action="store_true", help="Skip the Bronze DQ gate.")
    args = parser.parse_args()

    spark = get_spark_session("bronze-range")
    try:
        for d in daterange(args.start_date, args.end_date):
            ingest_clients(spark, d, args.landing_root, args.lakehouse_root)
            counts: dict[str, int] = {}
            for job in (ingest_reference, ingest_hr, ingest_finance, ingest_crm_surveys):
                counts.update(job.run(spark, d, args.landing_root, args.lakehouse_root))
            if not args.skip_dq:
                dq_bronze_gate.run(spark, d, args.lakehouse_root, run_id=f"range-{d}")
            print(f"{d}: {counts}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
