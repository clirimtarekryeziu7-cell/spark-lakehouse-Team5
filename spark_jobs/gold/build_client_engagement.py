"""Gold mart `gold_client_engagement`: daily CRM activity per client and event type.

Grain: `(client_id, client_tier, event_type, event_date)`, where `event_date` is the UTC date of
the event.

Metrics:
- `event_count`: number of events.
- `avg_api_latency_ms`: mean `latency_ms` of `api_call` events; NULL for other event types.
- `p95_api_latency_ms`: 95th percentile of the same latencies (cannot be summed or averaged up).
- `latency_sample_count`: events behind both, so a roll-up of the mean can weight it correctly.
- `rate_limited_count`: `api_call` events answered with HTTP 429.
- `critical_ticket_count`: `support_ticket` events with `severity` = `critical`.
- `pipeline_arr_delta_eur`: open pipeline. An opportunity, `(client_id, opportunity_id)`, appears in
  many `contract_renewal` events. Repeated events carry a new amount for the same opportunity, so
  only its latest event counts, as its current value, and only if its stage is open (discovery,
  proposal, negotiation). The value sits on the date of that latest event and can move when a newer
  event arrives.

Rebuilt from all of silver_crm_events and overwritten on every run, so re-running any date gives
the same table.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import row_count_record
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import validate_batch_date, write_full_load
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.finance_common import read_silver_table, unique_key_violations

SOURCE_TABLE = "silver_crm_events"
GOLD_TABLE = "gold_client_engagement"
GRAIN = ["client_id", "client_tier", "event_type", "event_date"]
OPEN_STAGES = ("discovery", "proposal", "negotiation")
EXPECTED_SCHEMA = {
    "client_id": "string",
    "client_tier": "string",
    "event_type": "string",
    "event_date": "date",
    "event_count": "bigint",
    "avg_api_latency_ms": "double",
    "p95_api_latency_ms": "double",
    "latency_sample_count": "bigint",
    "rate_limited_count": "bigint",
    "critical_ticket_count": "bigint",
    "pipeline_arr_delta_eur": "double",
}


def build_client_engagement(events: DataFrame) -> DataFrame:
    """Aggregate Silver events to one row per client, tier, event type and day."""
    # `when` without `otherwise` gives NULL, which `avg`, `count` and `sum` all skip.
    api_latency = F.when(F.col("event_type") == "api_call", F.col("latency_ms"))
    critical = F.when(
        (F.col("event_type") == "support_ticket") & (F.col("severity") == "critical"), 1
    )
    rate_limited = F.when((F.col("event_type") == "api_call") & (F.col("status_code") == 429), 1)
    # Newest first within each opportunity. An event without an `opportunity_id` stands alone.
    newest_first = Window.partitionBy(
        "client_id", "event_type", F.coalesce("opportunity_id", "event_id")
    ).orderBy(F.col("event_ts").desc(), F.col("event_id").desc())
    open_arr = F.when(
        (F.col("event_type") == "contract_renewal")
        & (F.col("_recency") == 1)
        & F.col("stage").isin(*OPEN_STAGES),
        F.col("arr_delta_eur"),
    )
    ranked = events.withColumn("_recency", F.row_number().over(newest_first))
    return ranked.groupBy(*GRAIN).agg(
        F.count(F.lit(1)).alias("event_count"),
        F.avg(api_latency).alias("avg_api_latency_ms"),
        F.percentile(api_latency, 0.95).alias("p95_api_latency_ms"),
        F.count(api_latency).alias("latency_sample_count"),
        F.count(rate_limited).alias("rate_limited_count"),
        F.count(critical).alias("critical_ticket_count"),
        F.coalesce(F.sum(open_arr), F.lit(0.0)).alias("pipeline_arr_delta_eur"),
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold_client_engagement`; `batch_date` only labels the audit rows."""
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or str(uuid.uuid4())
    events = read_silver_table(spark, root, SOURCE_TABLE)

    out = build_client_engagement(events).cache()
    try:
        rows = out.count()
        source_rows = events.count()
        aggregated = out.agg(F.sum("event_count")).first()[0] or 0
        actual = {f.name: f.dataType.simpleString() for f in out.schema.fields}
        wrong_columns = sum(1 for c, t in EXPECTED_SCHEMA.items() if actual.get(c) != t)
        info = {
            "run_id": run_id,
            "batch_date": batch_date,
            "layer": "gold",
            "table_name": GOLD_TABLE,
        }
        results = [
            row_count_record(out, **info),
            _result("expected_schema", wrong_columns, len(EXPECTED_SCHEMA), **info),
            # An empty source would pass every other check and overwrite the mart with nothing.
            _result("input_not_empty", int(source_rows == 0), 1, **info),
            *[check_not_null(out, column, **info) for column in [*GRAIN, "event_count"]],
            _result("unique_grain", unique_key_violations(out, *GRAIN), rows, **info),
            _result("event_reconciliation", abs(source_rows - aggregated), source_rows, **info),
        ]
        write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
        enforce_dq_gate(results)  # before the write: a failed gate leaves the mart as it was
        write_full_load(out, join_path(root, "gold", GOLD_TABLE))
    finally:
        out.unpersist()

    print(f"{GOLD_TABLE} {batch_date}: {rows} rows from {source_rows} events", flush=True)
    return {"rows": rows, "events": source_rows}


def _result(check_name: str, failed: int, total: int, **info: str) -> DQCheckResult:
    """ERROR check on the Gold mart (`failed` > 0 fails the gate)."""
    return DQCheckResult(
        run_id=info["run_id"],
        batch_date=date.fromisoformat(info["batch_date"]),
        layer=info["layer"],
        table_name=info["table_name"],
        check_name=check_name,
        severity="ERROR",
        status="FAIL" if failed else "PASS",
        failed_count=int(failed),
        total_count=int(total),
        checked_at=datetime.now(timezone.utc),
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
