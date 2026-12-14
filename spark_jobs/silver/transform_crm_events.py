"""Silver transformation for `crm_events`: parse, quarantine, deduplicate and enrich.

- `timestamp` becomes a UTC `TIMESTAMP` (`event_ts`); the polymorphic `payload` is parsed into
  typed columns for all five `event_type` variants, and kept verbatim in `payload_raw`.
- Events are left-joined to `silver_clients` with a Broadcast Join, the mitigation for the
  `VIP_CORP_001` key skew (evidence in `docs/architecture.md` §5).
- Invalid rows (including events of unknown clients, the same rule as `silver_projects`) and extra
  copies of an `event_id` go to `silver_quarantine/crm_events` with `dq_reasons`; nothing is
  dropped.
- A numeric payload value that cannot be typed becomes NULL, and an event missing a payload field
  of its own `event_type` keeps NULL there. Each case is counted by a WARN check; the event stays
  in Silver and `payload_raw` keeps the original.
- DQ results are written to `dq_audit_results`; a failed ERROR check stops the job before the
  Silver table is written.

Both outputs replace only the `_batch_date` partition, so re-running a date is idempotent.
"""

from __future__ import annotations

import argparse

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.checks import check_expected_schema
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import (
    BATCH_DATE_COL,
    CORRUPT_RECORD_COL,
    partition_predicate,
    replace_partition,
    validate_batch_date,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.crm_checks import build_result, quarantine_ratio_result

TABLE_NAME = "silver_crm_events"
VALID_EVENT_TYPES = (
    "page_view",
    "support_ticket",
    "contract_renewal",
    "api_call",
    "meeting_logged",
)

# The payload attributes each `event_type` is expected to carry.
EVENT_TYPE_FIELDS = {
    "api_call": ("endpoint", "status_code", "latency_ms", "region"),
    "support_ticket": ("ticket_id", "severity", "module", "sla_hours"),
    "page_view": ("path", "referrer", "duration_sec", "device"),
    "meeting_logged": ("meeting_type", "attendees_count", "outcome", "next_step_days"),
    "contract_renewal": ("opportunity_id", "stage", "arr_delta_eur", "probability"),
}

# Attributes of every `payload` variant. A column is NULL for event types that do not carry it.
PAYLOAD_FIELDS = {
    # api_call
    "endpoint": "string",
    "status_code": "int",
    "latency_ms": "int",
    "region": "string",
    # support_ticket
    "ticket_id": "string",
    "severity": "string",
    "module": "string",
    "sla_hours": "int",
    # page_view
    "path": "string",
    "referrer": "string",
    "duration_sec": "int",
    "device": "string",
    # meeting_logged
    "meeting_type": "string",
    "attendees_count": "int",
    "outcome": "string",
    "next_step_days": "int",
    # contract_renewal
    "opportunity_id": "string",
    "stage": "string",
    "arr_delta_eur": "double",
    "probability": "double",
}
# Read every value as a string first so one badly typed field cannot blank out its neighbours.
PAYLOAD_SCHEMA = ", ".join(f"{name} string" for name in PAYLOAD_FIELDS)
_PAYLOAD_TYPES = {"string": StringType(), "int": IntegerType(), "double": DoubleType()}
SILVER_CRM_EVENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("client_id", StringType()),
        StructField("event_type", StringType()),
        StructField("timestamp_raw", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("event_date", DateType()),
        StructField("payload_raw", StringType()),
        *[StructField(name, _PAYLOAD_TYPES[dtype]) for name, dtype in PAYLOAD_FIELDS.items()],
        StructField(BATCH_DATE_COL, DateType()),
        StructField("_ingested_at", TimestampType()),
        StructField("_source_file", StringType()),
        StructField("client_name", StringType()),
        StructField("client_tier", StringType()),
    ]
)
INTEGER_PATTERN = r"^\s*[+-]?\d+\s*$"
# Helper columns, removed before any table is written.
BAD_FIELD_COL = "_bad_field_type"
MISSING_FIELD_COL = "_missing_payload_field"


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _typed_attribute(name: str, dtype: str) -> Column:
    """Cast one payload value; an integer field accepts whole numbers only (no truncation)."""
    raw = F.col(f"_payload.{name}")
    if dtype == "int":
        return F.when(raw.rlike(INTEGER_PATTERN), raw.cast(dtype))
    return raw.cast(dtype)


def _missing_required_field() -> Column:
    """True when a payload lacks (or leaves blank) a field its own `event_type` should carry."""
    missing = F.lit(False)
    for event_type, names in EVENT_TYPE_FIELDS.items():
        for name in names:
            blank = F.coalesce(F.trim(F.col(f"_payload.{name}")), F.lit("")) == ""
            missing = missing | ((F.col("event_type") == event_type) & blank)
    return F.coalesce(missing, F.lit(False))


def parse_events(bronze_df: DataFrame) -> DataFrame:
    """Type the raw columns and attach `dq_reasons` (empty array for rows that pass every rule)."""
    parsed = bronze_df.select(
        _clean_str("event_id").alias("event_id"),
        _clean_str("client_id").alias("client_id"),
        _clean_str("event_type").alias("event_type"),
        F.col("timestamp").alias("timestamp_raw"),
        F.to_timestamp("timestamp").alias("event_ts"),
        F.col("payload").alias("payload_raw"),
        F.from_json("payload", PAYLOAD_SCHEMA).alias("_payload"),
        F.from_json("payload", "map<string,string>").isNull().alias("_bad_payload"),
        BATCH_DATE_COL,
        "_ingested_at",
        "_source_file",
        CORRUPT_RECORD_COL,
    )
    reasons = F.array(
        F.when(F.col(CORRUPT_RECORD_COL).isNotNull(), F.lit("malformed_record")),
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(F.col("event_ts").isNull(), F.lit("invalid_timestamp")),
        F.when(
            F.col("event_type").isNull() | ~F.col("event_type").isin(*VALID_EVENT_TYPES),
            F.lit("invalid_event_type"),
        ),
        F.when(F.col("_bad_payload"), F.lit("invalid_payload")),
    )
    attributes = [
        _typed_attribute(name, dtype).alias(name) for name, dtype in PAYLOAD_FIELDS.items()
    ]
    # True when a numeric value is present in the payload but could not be typed.
    bad_field = F.lit(False)
    for name, dtype in PAYLOAD_FIELDS.items():
        if dtype != "string":
            present = F.col(f"_payload.{name}").isNotNull()
            bad_field = bad_field | (present & _typed_attribute(name, dtype).isNull())
    return parsed.withColumn("dq_reasons", F.filter(reasons, lambda r: r.isNotNull())).select(
        "event_id",
        "client_id",
        "event_type",
        "timestamp_raw",
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        "payload_raw",
        *attributes,
        bad_field.alias(BAD_FIELD_COL),
        _missing_required_field().alias(MISSING_FIELD_COL),
        BATCH_DATE_COL,
        "_ingested_at",
        "_source_file",
        CORRUPT_RECORD_COL,
        "dq_reasons",
    )


def match_clients(checked_df: DataFrame, clients_df: DataFrame) -> DataFrame:
    """Broadcast-join the client dimension and flag a `client_id` it does not contain."""
    joined = checked_df.join(
        F.broadcast(clients_df.withColumn("_known_client", F.lit(True))),
        on="client_id",
        how="left",
    )
    unknown = F.col("client_id").isNotNull() & F.col("_known_client").isNull()
    return joined.withColumn(
        "dq_reasons",
        F.when(unknown, F.concat("dq_reasons", F.array(F.lit("unknown_client_id")))).otherwise(
            F.col("dq_reasons")
        ),
    ).drop("_known_client")


def flag_duplicates(checked_df: DataFrame) -> DataFrame:
    """Mark every extra copy of an `event_id`, among otherwise valid rows, as `duplicate_event_id`.

    The copy kept is the earliest `event_ts`, then the lowest `client_id`, `event_type`,
    `payload_raw`, `_source_file` and `timestamp_raw`, so re-runs always keep the same content.
    """
    passed = F.size("dq_reasons") == 0
    window = Window.partitionBy("event_id", passed).orderBy(
        "event_ts", "client_id", "event_type", "payload_raw", "_source_file", "timestamp_raw"
    )
    return (
        checked_df.withColumn("_rn", F.row_number().over(window))
        .withColumn(
            "dq_reasons",
            F.when(passed & (F.col("_rn") > 1), F.array(F.lit("duplicate_event_id"))).otherwise(
                F.col("dq_reasons")
            ),
        )
        .drop("_rn")
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build the `batch_date` partition of `silver_crm_events` and its quarantine."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    silver_path = join_path(lakehouse, "silver", TABLE_NAME)
    quarantine_path = join_path(lakehouse, "silver_quarantine", "crm_events")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    bronze_df = (
        spark.read.format("delta")
        .load(join_path(lakehouse, "bronze", "crm_events"))
        .where(partition_predicate(batch_date))
    )
    clients_df = (
        spark.read.format("delta")
        .load(join_path(lakehouse, "silver", "silver_clients"))
        .select("client_id", "client_name", F.col("tier").alias("client_tier"))
    )

    # Cached because the counts, checks and writes below all reuse these rows.
    checked_df = flag_duplicates(match_clients(parse_events(bronze_df), clients_df)).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    valid_df = checked_df.filter(F.size("dq_reasons") == 0).drop("dq_reasons", CORRUPT_RECORD_COL)
    quarantine_df = checked_df.filter(F.size("dq_reasons") > 0).drop(
        "client_name", "client_tier", BAD_FIELD_COL, MISSING_FIELD_COL
    )

    silver_df = valid_df.drop(BAD_FIELD_COL, MISSING_FIELD_COL)

    try:
        read_count = bronze_df.count()
        quarantined_count = quarantine_df.count()
        valid_count = valid_df.count()
        unknown_clients = quarantine_df.filter(
            F.array_contains("dq_reasons", "unknown_client_id")
        ).count()
        bad_field_rows = valid_df.filter(BAD_FIELD_COL).count()
        missing_field_rows = valid_df.filter(MISSING_FIELD_COL).count()

        info = {
            "run_id": run_id or f"manual-{batch_date}",
            "batch_date": batch_date,
            "table_name": TABLE_NAME,
        }
        silver_info = {**info, "layer": "silver"}
        duplicate_keys = valid_count - valid_df.select("event_id").distinct().count()
        results = [
            check_not_null(valid_df, "event_id", severity="ERROR", **silver_info),
            check_not_null(valid_df, "client_id", severity="ERROR", **silver_info),
            check_not_null(valid_df, "client_name", severity="ERROR", **silver_info),
            check_expected_schema(silver_df, SILVER_CRM_EVENTS_SCHEMA, **silver_info),
            build_result("unique_event_id", "ERROR", duplicate_keys, valid_count, **info),
            build_result(
                "row_reconciliation",
                "ERROR",
                abs(read_count - valid_count - quarantined_count),
                read_count,
                **info,
            ),
            quarantine_ratio_result(quarantined_count, read_count, **info),
            build_result("unknown_client_id", "WARN", unknown_clients, read_count, **info),
            build_result("payload_field_types", "WARN", bad_field_rows, valid_count, **info),
            build_result(
                "payload_required_fields", "WARN", missing_field_rows, valid_count, **info
            ),
        ]

        replace_partition(spark, quarantine_df, quarantine_path, batch_date)
        write_audit_results(spark, results, audit_path)
        enforce_dq_gate(results)
        replace_partition(spark, silver_df, silver_path, batch_date)
    finally:
        checked_df.unpersist()

    print(
        f"{batch_date} read: {read_count} quarantined: {quarantined_count} "
        f"saved for this date: {valid_count}",
        flush=True,
    )
    return {"read": read_count, "valid": valid_count, "quarantined": quarantined_count}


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
