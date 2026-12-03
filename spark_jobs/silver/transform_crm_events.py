"""Silver skew-optimized transformation skeleton for `silver_crm_events`.

TODO (Student Deliverable):
1. Parse `timestamp` into UTC `TIMESTAMP` and extract structured attributes from
   the polymorphic `payload` JSON across all 5 `event_type` variants (`page_view`,
   `support_ticket`, `contract_renewal`, `api_call`, `meeting_logged`).
2. Enrich events by joining with `silver_clients` using an explicit skew-handling
   strategy (Broadcast Join, AQE skew join, or Key Salting) to handle `VIP_CORP_001`
   (~45% of all events).
3. Capture baseline vs. optimized Spark UI metrics/screenshots from the Spark
   History Server (`http://localhost:18080`) for `docs/architecture.md`.

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.1, 4.2.B.6) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import get_spark_session


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """TODO: Build `silver/silver_crm_events` with documented skew mitigation."""
    from pyspark.sql import functions as F

    from spark_jobs.common.spark_session import get_lakehouse_root, join_path

    lakehouse = get_lakehouse_root(lakehouse_root)
    bronze_path = join_path(lakehouse, "bronze", "crm_events")

    bronze_df = spark.read.format("delta").load(bronze_path).filter(
        F.col("_batch_date") == batch_date
    )
    print("rows read:", bronze_df.count())


    parsed_df = bronze_df.select(
        "event_id",
        "client_id",
        "event_type",
        F.to_timestamp("timestamp").alias("event_ts"),
        F.col("payload").alias("payload_raw"),
        F.get_json_object("payload", "$.latency_ms").cast("int").alias("latency_ms"),
        F.get_json_object("payload", "$.status_code").cast("int").alias("status_code"),
        F.get_json_object("payload", "$.severity").alias("severity"),
        F.get_json_object("payload", "$.arr_delta_eur").cast("double").alias("arr_delta_eur"),
        "_batch_date",
        "_ingested_at",
        "_source_file",
        "_corrupt_record",
    )
    reasons = F.array(
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_record")),
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(F.col("event_ts").isNull(), F.lit("invalid_timestamp")),
        F.when(
            F.col("event_type").isNull()
            | ~F.col("event_type").isin(
                "page_view", "support_ticket", "contract_renewal", "api_call", "meeting_logged"
            ),
            F.lit("invalid_event_type"),
        ),
    )
    checked_df = parsed_df.withColumn("dq_reasons", F.filter(reasons, lambda r: r.isNotNull()))
    quarantine_df = checked_df.filter(F.size("dq_reasons") > 0)
    valid_df = checked_df.filter(F.size("dq_reasons") == 0).drop("dq_reasons")
    print("valid:", valid_df.count(), "quarantined:", quarantine_df.count())

    clients_df = spark.read.format("delta").load(
        join_path(lakehouse, "silver", "silver_clients")
    ).select("client_id", "client_name", "tier")

    enriched_df = valid_df.join(F.broadcast(clients_df), on="client_id", how="left")
    print("after join:", enriched_df.count())
    enriched_df.select("client_id", "client_name", "tier", "event_type").show(5)


    silver_path = join_path(lakehouse, "silver", "silver_crm_events")
    quarantine_path = join_path(lakehouse, "silver_quarantine", "crm_events")

    for table_df, path in ((enriched_df, silver_path), (quarantine_df, quarantine_path)):
        table_df.write.format("delta").mode("overwrite").option(
            "replaceWhere", f"_batch_date = '{batch_date}'"
        ).partitionBy("_batch_date").save(path)

    saved_df = spark.read.format("delta").load(silver_path)
    print("saved for this date:", saved_df.filter(F.col("_batch_date") == batch_date).count())

    from dq.framework import check_not_null, enforce_dq_gate, write_audit_results

    info = {
        "run_id": run_id or f"manual-{batch_date}",
        "batch_date": batch_date,
        "layer": "silver",
        "table_name": "silver_crm_events",
    }
    results = [
        check_not_null(enriched_df, "event_id", severity="ERROR", **info),
        check_not_null(enriched_df, "client_id", severity="ERROR", **info),
        check_not_null(enriched_df, "client_name", severity="WARN", **info),
    ]
    write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
    enforce_dq_gate(results)

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_crm_events.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-crm-events")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
