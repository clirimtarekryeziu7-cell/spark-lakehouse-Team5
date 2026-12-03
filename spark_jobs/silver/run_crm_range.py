"""Run the CRM Silver jobs over a date range in one SparkSession (backfills and verification).

The full-load dimensions (`silver_clients`, `silver_projects`) are built once for `--end-date`;
`silver_crm_events` is built for every date exactly as a single daily run would.

    spark-submit spark_jobs/silver/run_crm_range.py --start-date 2026-01-01 --end-date 2026-01-14
"""

from __future__ import annotations

import argparse
import time

from spark_jobs.bronze.run_bronze_range import daterange
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.silver import transform_crm_events, transform_projects
from spark_jobs.silver.transform_clients import transform_clients


def main() -> None:
    parser = argparse.ArgumentParser(description="Run CRM Silver over a date range.")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args()
    dates = daterange(args.start_date, args.end_date)

    spark = get_spark_session("silver-crm-range")
    try:
        started = time.perf_counter()
        transform_clients(spark, args.end_date, args.lakehouse_root)
        transform_projects.run(spark, args.end_date, args.lakehouse_root)
        totals = {"read": 0, "valid": 0, "quarantined": 0}
        for batch_date in dates:
            counts = transform_crm_events.run(spark, batch_date, args.lakehouse_root)
            totals = {key: totals[key] + counts[key] for key in totals}
        elapsed = time.perf_counter() - started
        print(f"TOTAL days={len(dates)} {totals} seconds={elapsed:.0f}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
