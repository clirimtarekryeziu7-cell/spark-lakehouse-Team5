"""Skew benchmark for `crm_events` JOIN `silver_clients` (evidence for `docs/architecture.md` §5).

Runs the same enrichment join with one of two strategies and writes to Spark's `noop` sink, so no
Lakehouse table is modified. Compare the two applications in the Spark History Server.

- `baseline`: broadcast and AQE disabled, forcing a shuffle Sort-Merge Join on `client_id`.
- `broadcast`: `silver_clients` is broadcast to every executor, so events are not shuffled by key.

Events are read from every `crm_events` Landing partition to make the skew visible.
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from spark_jobs.bronze.ingest_crm_surveys import CRM_EVENTS_RAW_SCHEMA
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

BASELINE_CONF = {
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.enabled": "false",
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark crm_events skew strategies.")
    parser.add_argument("--strategy", required=True, choices=("baseline", "broadcast"))
    args = parser.parse_args()

    spark = get_spark_session(
        f"crm-skew-{args.strategy}",
        extra_conf=BASELINE_CONF if args.strategy == "baseline" else None,
    )
    try:
        events = spark.read.schema(CRM_EVENTS_RAW_SCHEMA).json(
            join_path(get_landing_root(), "crm_events", "date=*", "part-000.jsonl")
        )
        clients = (
            spark.read.format("delta")
            .load(join_path(get_lakehouse_root(), "silver", "silver_clients"))
            .select("client_id", "client_name", "tier")
        )
        right = F.broadcast(clients) if args.strategy == "broadcast" else clients.hint("merge")
        enriched = events.join(right, on="client_id", how="left")

        spark.sparkContext.setJobDescription(f"crm skew join ({args.strategy})")
        started = time.perf_counter()
        enriched.write.format("noop").mode("overwrite").save()
        elapsed = time.perf_counter() - started

        enriched.explain()
        print(f"RESULT strategy={args.strategy} join_seconds={elapsed:.1f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
