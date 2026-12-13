"""Silver transformation & quarantine for `silver_timesheets` (owner: Hnin).

Per `batch_date` (the 200-day data has no `ts_id` in more than one daily batch, see
`docs/qa_verification.md` §2, so each day is processed on its own):

1. **Dedup by `ts_id`.** Copies differ only in `hours`. Deterministic tie-breaker: a copy with
   valid hours (0 < hours <= 24) first, then non-NULL `project_id`, then the *lower* `hours`
   (conservative: never attribute more labour cost than the smallest reported value), then a
   whole-row hash. The extra copies go to quarantine as `duplicate_ts_id` (plus any rule they
   also break); nothing is dropped.
2. **Validate.** Quarantine reasons: `missing_project_id`, `non_positive_hours`,
   `hours_exceed_24`, `post_termination_entry` (`work_date >=` the employee's earliest
   `termination_date` in `silver_employees_scd2`), plus `missing_ts_id` / `missing_emp_id` /
   `missing_work_date` / `missing_hours`, `unknown_emp_id` (no employee version covers
   `work_date`) and `unknown_project_id` (not in `silver_projects`, so a timesheet on a
   project that Silver quarantined is quarantined too).
3. **Write** valid rows to `silver/silver_timesheets` and quarantine rows to
   `silver_quarantine/timesheets`, each by atomic `replaceWhere` on `_batch_date`. These are
   two commits: if the second fails, re-run the date.
4. **DQ** (written to `dq_audit_results`, ERROR checks before any write): row reconciliation
   (every Bronze row comes out exactly once), expected schema, not-null and unique `ts_id`;
   quarantine ratio (> 8%), duplicate rate (> 5%), zombie timesheets (> 0), unknown
   employees / projects (> 0) and `ts_id`s already in another Silver batch (> 0) as WARN;
   `row_count` INFO.

Requires `silver_employees_scd2` and `silver_projects` first. (DAG wiring is still to do: Phase 5.)
"""

from __future__ import annotations

import argparse
import logging
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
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
    partition_predicate,
    replace_partition,
    validate_batch_date,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

logger = logging.getLogger(__name__)

TABLE_NAME = "silver_timesheets"
QUARANTINE_RATIO_MAX = 0.08
DUPLICATE_RATE_MAX = 0.05

SILVER_TIMESHEETS_SCHEMA = StructType(
    [
        StructField("ts_id", StringType()),
        StructField("emp_id", StringType()),
        StructField("project_id", StringType()),
        StructField("work_date", DateType()),
        StructField("hours", DoubleType()),
        StructField(BATCH_DATE_COL, DateType()),
        StructField("_source_file", StringType()),
        StructField("_ingested_at", TimestampType()),
        StructField("_silver_updated_at", TimestampType()),
    ]
)

_SOURCE_COLS = ("ts_id", "emp_id", "project_id", "work_date", "hours")


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _valid_hours(hours: Column) -> Column:
    return hours.isNotNull() & ~F.isnan(hours) & (hours > 0) & (hours <= 24)


def dedup_timesheets(batch_df: DataFrame) -> DataFrame:
    """Rank copies of each `ts_id`; extra copies get `dq_reasons = [duplicate_ts_id]`.

    Returns every input row with `dq_reasons` (empty for the kept copy) and `_dup_count`
    (number of copies of that `ts_id`). Rows with NULL `ts_id` are not grouped together.
    """
    df = batch_df
    for c in ("ts_id", "emp_id", "project_id"):
        df = df.withColumn(c, _clean_str(c))
    df = df.withColumn(
        "_row_hash",
        F.sha2(F.to_json(F.struct(*_SOURCE_COLS, "_source_file")), 256),
    )
    key = F.coalesce(F.col("ts_id"), F.concat(F.lit("<null>"), F.col("_row_hash")))
    order = Window.partitionBy(key).orderBy(
        F.when(_valid_hours(F.col("hours")), 0).otherwise(1),
        F.when(F.col("project_id").isNotNull(), 0).otherwise(1),
        F.col("hours").asc_nulls_last(),
        F.col("_row_hash"),
    )
    return (
        df.withColumn("_dup_rank", F.row_number().over(order))
        .withColumn("_dup_count", F.count(F.lit(1)).over(Window.partitionBy(key)))
        .withColumn(
            "dq_reasons",
            F.when(F.col("_dup_rank") > 1, F.array(F.lit("duplicate_ts_id"))).otherwise(
                F.array().cast("array<string>")
            ),
        )
        .drop("_dup_rank", "_row_hash")
    )


def validate_timesheets(
    deduped: DataFrame, employees_scd2: DataFrame, projects: DataFrame
) -> DataFrame:
    """Add rule violations to `dq_reasons` (extra copies keep `duplicate_ts_id` plus any rule
    they also break). One output row per input row: both lookups are pre-aggregated per key.
    """
    # Does an employee version cover `work_date`? (`unknown_emp_id` otherwise.) Versions never
    # overlap (scd2_no_overlaps), but dedupe the match anyway so a broken SCD2 table can't
    # multiply rows.
    versions = employees_scd2.select(
        F.col("emp_id").alias("_v_emp_id"),
        F.col("valid_from").alias("_v_from"),
        F.col("valid_to").alias("_v_to"),
    )
    covered = (
        deduped.select("emp_id", "work_date")
        .distinct()
        .join(
            versions,
            (F.col("emp_id") == F.col("_v_emp_id"))
            & F.col("work_date").between(F.col("_v_from"), F.col("_v_to")),
        )
        .select("emp_id", "work_date", F.lit(True).alias("_has_version"))
        .distinct()
    )
    # Earliest termination_date across all of the employee's versions (latest knowledge in
    # SCD2), not just the version valid on work_date. This still catches a zombie when the
    # termination-day snapshot was quarantined or the date was backdated in a later snapshot
    # (on the next re-run of that date). Assumes no rehires (none in the 200 days).
    terminations = employees_scd2.groupBy("emp_id").agg(
        F.min("termination_date").alias("_termination_date")
    )
    project_ids = projects.select(F.trim(F.col("project_id")).alias("_p_project_id")).distinct()

    joined = (
        deduped.join(covered, ["emp_id", "work_date"], "left")
        .join(terminations, "emp_id", "left")
        .join(F.broadcast(project_ids), F.col("project_id") == F.col("_p_project_id"), "left")
    )

    hours = F.col("hours")
    rules = F.array(
        F.when(F.col("ts_id").isNull(), F.lit("missing_ts_id")),
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        F.when(F.col("work_date").isNull(), F.lit("missing_work_date")),
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(
            F.col("project_id").isNotNull() & F.col("_p_project_id").isNull(),
            F.lit("unknown_project_id"),
        ),
        F.when(hours.isNull() | F.isnan(hours), F.lit("missing_hours")),
        F.when(hours <= 0, F.lit("non_positive_hours")),
        # NaN > 24 is true in Spark; a NaN is already `missing_hours`.
        F.when((hours > 24) & ~F.isnan(hours), F.lit("hours_exceed_24")),
        F.when(
            F.col("emp_id").isNotNull()
            & F.col("work_date").isNotNull()
            & F.col("_has_version").isNull(),
            F.lit("unknown_emp_id"),
        ),
        F.when(
            F.col("_termination_date").isNotNull()
            & (F.col("work_date") >= F.col("_termination_date")),
            F.lit("post_termination_entry"),
        ),
    )
    return joined.withColumn(
        "dq_reasons",
        F.concat(F.col("dq_reasons"), F.filter(rules, lambda r: r.isNotNull())),
    ).drop("_has_version", "_termination_date", "_p_project_id")


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build one `_batch_date` of `silver_timesheets`; return row counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(lakehouse, "bronze", "timesheets")
    scd2_path = join_path(lakehouse, "silver", "silver_employees_scd2")
    projects_path = join_path(lakehouse, "silver", "silver_projects")
    silver_path = join_path(lakehouse, "silver", TABLE_NAME)
    quarantine_path = join_path(lakehouse, "silver_quarantine", "timesheets")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    for path, job in (
        (scd2_path, "transform_employees_scd2"),
        (projects_path, "transform_projects"),
    ):
        if not DeltaTable.isDeltaTable(spark, path):
            raise FileNotFoundError(f"{path} not found: run {job} before transform_timesheets.")

    batch = spark.read.format("delta").load(bronze_path).where(partition_predicate(batch_date))
    bronze_cols = batch.columns
    evaluated = validate_timesheets(
        dedup_timesheets(batch),
        spark.read.format("delta").load(scd2_path),
        spark.read.format("delta").load(projects_path),
    ).cache()
    try:
        is_valid = F.size("dq_reasons") == 0
        is_duplicate = F.array_contains("dq_reasons", "duplicate_ts_id")
        valid = (
            evaluated.filter(is_valid)
            .withColumn("_silver_updated_at", F.current_timestamp())
            .select(*[f.name for f in SILVER_TIMESHEETS_SCHEMA.fields])
        )
        quarantine = evaluated.filter(~is_valid).select(*bronze_cols, "dq_reasons")

        raw_count = batch.count()  # counted from Bronze, not after the joins
        evaluated_count = evaluated.count()
        valid_count = valid.count()
        duplicate_count = evaluated.filter(is_duplicate).count()
        quarantine_count = evaluated.filter(~is_valid & ~is_duplicate).count()  # rule violations
        quarantined_total = evaluated_count - valid_count  # rule violations + duplicate copies
        zombie_count = evaluated.filter(
            ~is_duplicate & F.array_contains("dq_reasons", "post_termination_entry")
        ).count()

        cross_batch = 0
        if DeltaTable.isDeltaTable(spark, silver_path):
            other_batches = (
                spark.read.format("delta")
                .load(silver_path)
                .where(f"NOT ({partition_predicate(batch_date)})")
                .select("ts_id")
            )
            cross_batch = valid.join(other_batches, "ts_id", "left_semi").count()

        common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="silver")
        results = [
            # Every Bronze row must come out exactly once (valid or quarantined).
            check_rate(
                abs(evaluated_count - raw_count),
                raw_count,
                check_name="row_reconciliation",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            check_expected_schema(valid, SILVER_TIMESHEETS_SCHEMA, table_name=TABLE_NAME, **common),
            check_not_null(valid, "ts_id", table_name=TABLE_NAME, **common),
            check_unique_key(valid, ["ts_id"], table_name=TABLE_NAME, **common),
            row_count_record(valid, table_name=TABLE_NAME, **common),
            # All quarantined rows / batch rows (assignment §4.3 wording); duplicates also get
            # their own `duplicate_rate` check below.
            check_quarantine_ratio(
                valid_count,
                quarantined_total,
                max_ratio=QUARANTINE_RATIO_MAX,
                table_name=TABLE_NAME,
                **common,
            ),
            check_rate(
                duplicate_count,
                raw_count,
                check_name="duplicate_rate",
                max_ratio=DUPLICATE_RATE_MAX,
                table_name=TABLE_NAME,
                **common,
            ),
            check_rate(
                zombie_count,
                raw_count - duplicate_count,
                check_name="zombie_timesheets",
                table_name=TABLE_NAME,
                **common,
            ),
            check_rate(
                cross_batch,
                valid_count,
                check_name="cross_batch_duplicate_ts_id",
                table_name=TABLE_NAME,
                **common,
            ),
            # Orphans get their own counts: `quarantine_ratio` WARNs every day, so it would
            # hide a spike.
            *[
                check_rate(
                    evaluated.filter(
                        ~is_duplicate & F.array_contains("dq_reasons", reason)
                    ).count(),
                    raw_count - duplicate_count,
                    check_name=reason,
                    table_name=TABLE_NAME,
                    **common,
                )
                for reason in ("unknown_emp_id", "unknown_project_id")
            ],
        ]
        write_audit_results(spark, results, audit_path)
        enforce_dq_gate(results)  # raises before the partition is replaced

        replace_partition(spark, quarantine, quarantine_path, batch_date)
        replace_partition(spark, valid, silver_path, batch_date)
        counts = {
            "raw": raw_count,
            "valid": valid_count,
            "duplicates": duplicate_count,
            "quarantined_invalid": quarantine_count,
            "zombies": zombie_count,
        }
        logger.info("silver_timesheets batch_date=%s: %s", batch_date, counts)
        return counts
    finally:
        evaluated.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transform bronze/timesheets into silver_timesheets."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-timesheets")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"silver_timesheets batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
