"""Silver SCD Type 2 build for `silver_employees_scd2` (owner: Hnin).

Design (documented in `docs/architecture.md` §3):

- **Full recompute** from every `bronze/employees` daily snapshot, then overwrite. The table
  is small (1,200 employees x <=270 days), and a full rebuild makes the result depend only on
  what is in Bronze: re-running any `batch_date`, in any order, gives the same table.
- **Validation first.** Each snapshot row is typed and checked; rows that fail (or are extra
  copies of the same employee on the same day) go to `silver_quarantine/employees` with
  `dq_reasons` (partitioned by their `_batch_date`, rebuilt with the history) and are left out
  of the history instead of corrupting it. A quarantined snapshot row just means the
  employee's previous version stays open across that day.
- **Change detection** on the 6 tracked attributes (`department`, `role`, `hourly_rate_eur`,
  `is_active`, `termination_date`, `churn_type`) via a NULL-safe hash compared with the
  previous snapshot of the same employee. Unchanged consecutive snapshots collapse into one
  version; A -> B -> A produces three versions.
- **Closed interval** `[valid_from, valid_to]`: `valid_from` = first `snapshot_date` of the
  version, `valid_to` = day before the next version starts, or `9999-12-31` for the current
  version (`is_current = true`). Point-in-time join:
  `ts.work_date BETWEEN emp.valid_from AND emp.valid_to`.
- Untracked attributes (`seniority_level`, `work_mode`, ...) are taken from the first snapshot
  of each version. If one changes while the tracked attributes don't, the change is not kept;
  the `untracked_attribute_changed` WARN check counts those snapshots.
"""

from __future__ import annotations

import argparse
import logging
import uuid

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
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
    check_scd2_no_overlaps,
    check_scd2_single_current,
    check_unique_key,
    row_count_record,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.io import (
    BATCH_DATE_COL,
    CORRUPT_RECORD_COL,
    validate_batch_date,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

logger = logging.getLogger(__name__)

TABLE_NAME = "silver_employees_scd2"
OPEN_END_DATE = "9999-12-31"

VALID_DEPARTMENTS = ("Engineering", "Data", "Consulting", "Sales", "Finance", "Operations")
VALID_SENIORITY = ("Junior", "Mid", "Senior", "Lead", "Principal")
VALID_WORK_MODES = ("Remote", "Hybrid", "Onsite")
VALID_CHURN_TYPES = ("voluntary", "involuntary")

TRACKED_ATTRIBUTES = (
    "department",
    "role",
    "hourly_rate_eur",
    "is_active",
    "termination_date",
    "churn_type",
)
DATE_COLUMNS = ("hire_date", "last_promotion_date", "termination_date", "snapshot_date")

SILVER_EMPLOYEES_SCD2_SCHEMA = StructType(
    [
        StructField("emp_id", StringType()),
        StructField("full_name", StringType()),
        StructField("department", StringType()),
        StructField("role", StringType()),
        StructField("seniority_level", StringType()),
        StructField("hourly_rate_eur", DoubleType()),
        StructField("hire_date", DateType()),
        StructField("last_promotion_date", DateType()),
        StructField("work_mode", StringType()),
        StructField("distance_km", DoubleType()),
        StructField("manager_id", StringType()),
        StructField("is_active", BooleanType()),
        StructField("termination_date", DateType()),
        StructField("churn_type", StringType()),
        StructField("valid_from", DateType()),
        StructField("valid_to", DateType()),
        StructField("is_current", BooleanType()),
        StructField("_attr_hash", StringType()),
        StructField("_source_batch_date", DateType()),
        StructField("_silver_updated_at", TimestampType()),
    ]
)

_ISO_DATE = r"^\d{4}-\d{2}-\d{2}$"
_NUMBER = r"^-?\d+(\.\d+)?$"


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _parse_date(column_name: str) -> Column:
    """Parse strict `YYYY-MM-DD`; anything else becomes NULL (flagged by `_bad_value`)."""
    raw = F.col(column_name)
    return F.when(raw.rlike(_ISO_DATE), F.to_date(raw, "yyyy-MM-dd"))


def _bad_value(raw_column: str, typed: Column) -> Column:
    """True when a raw value is present but did not parse."""
    return F.col(raw_column).isNotNull() & typed.isNull()


def validate_snapshots(bronze_df: DataFrame) -> DataFrame:
    """Type every Bronze snapshot row and attach `dq_reasons` (empty array = valid)."""
    has_corrupt = CORRUPT_RECORD_COL in bronze_df.columns
    df = bronze_df
    for c, dtype in bronze_df.dtypes:
        if dtype == "string" and c not in (CORRUPT_RECORD_COL, "_source_file"):
            df = df.withColumn(c, _clean_str(c))

    typed = (
        df.withColumn(
            "_rate",
            F.when(
                F.col("hourly_rate_eur").rlike(_NUMBER), F.col("hourly_rate_eur").cast("double")
            ),
        )
        .withColumn(
            "_distance",
            F.when(F.col("distance_km").rlike(_NUMBER), F.col("distance_km").cast("double")),
        )
        .withColumn(
            "_active",
            F.when(F.lower("is_active") == "true", F.lit(True)).when(
                F.lower("is_active") == "false", F.lit(False)
            ),
        )
    )
    for c in DATE_COLUMNS:
        typed = typed.withColumn(f"_{c}", _parse_date(c))

    corrupt = F.col(CORRUPT_RECORD_COL).isNotNull() if has_corrupt else F.lit(False)
    reasons = F.array(
        F.when(corrupt, F.lit("malformed_record")),
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        F.when(F.col("_snapshot_date").isNull(), F.lit("invalid_snapshot_date")),
        F.when(
            F.col("_snapshot_date").isNotNull()
            & (F.col("_snapshot_date") != F.col(BATCH_DATE_COL)),
            F.lit("snapshot_date_mismatch"),
        ),
        F.when(
            F.col("department").isNull() | ~F.col("department").isin(*VALID_DEPARTMENTS),
            F.lit("invalid_department"),
        ),
        F.when(F.col("role").isNull(), F.lit("missing_role")),
        F.when(
            F.col("seniority_level").isNull() | ~F.col("seniority_level").isin(*VALID_SENIORITY),
            F.lit("invalid_seniority_level"),
        ),
        F.when(
            F.col("work_mode").isNull() | ~F.col("work_mode").isin(*VALID_WORK_MODES),
            F.lit("invalid_work_mode"),
        ),
        F.when(F.col("_rate").isNull() | (F.col("_rate") <= 0), F.lit("invalid_hourly_rate")),
        F.when(
            _bad_value("distance_km", F.col("_distance")) | (F.col("_distance") < 0),
            F.lit("invalid_distance_km"),
        ),
        F.when(F.col("_active").isNull(), F.lit("invalid_is_active")),
        F.when(F.col("_hire_date").isNull(), F.lit("invalid_hire_date")),
        F.when(
            _bad_value("last_promotion_date", F.col("_last_promotion_date")),
            F.lit("invalid_last_promotion_date"),
        ),
        F.when(
            _bad_value("termination_date", F.col("_termination_date")),
            F.lit("invalid_termination_date"),
        ),
        F.when(
            F.col("churn_type").isNotNull() & ~F.col("churn_type").isin(*VALID_CHURN_TYPES),
            F.lit("invalid_churn_type"),
        ),
        # Departures: inactive <=> termination_date and churn_type are populated.
        F.when(
            (F.col("_active") == F.lit(False))
            & (F.col("termination_date").isNull() | F.col("churn_type").isNull()),
            F.lit("inactive_without_termination"),
        ),
        F.when(
            (F.col("_active") == F.lit(True))
            & (F.col("termination_date").isNotNull() | F.col("churn_type").isNotNull()),
            F.lit("active_with_termination"),
        ),
    )
    evaluated = typed.withColumn("dq_reasons", F.filter(reasons, lambda r: r.isNotNull()))

    # Change-detection hash over the typed tracked attributes. `to_json(struct(...))` keeps
    # field names and NULLs distinct, so no separator / placeholder collisions.
    typed_tracked = {
        "department": F.col("department"),
        "role": F.col("role"),
        "hourly_rate_eur": F.col("_rate"),
        "is_active": F.col("_active"),
        "termination_date": F.col("_termination_date"),
        "churn_type": F.col("churn_type"),
    }
    evaluated = evaluated.withColumn(
        "_attr_hash",
        F.sha2(F.to_json(F.struct(*[c.alias(n) for n, c in typed_tracked.items()])), 256),
    ).withColumn(
        # Whole-row hash (excluding the per-run `_ingested_at`) = final, unique tie-breaker.
        "_row_hash",
        F.sha2(F.to_json(F.struct(*[c for c in bronze_df.columns if c != "_ingested_at"])), 256),
    )

    # Same employee more than once in one snapshot: among otherwise-valid rows keep one
    # (lowest attribute hash, then lowest row hash); the rest are quarantined, not dropped.
    per_day = Window.partitionBy("emp_id", "_snapshot_date", "_is_valid").orderBy(
        "_attr_hash", "_row_hash"
    )
    return (
        evaluated.withColumn("_is_valid", F.size("dq_reasons") == 0)
        .withColumn("_dup_rank", F.row_number().over(per_day))
        .withColumn(
            "dq_reasons",
            F.when(
                F.col("_is_valid") & (F.col("_dup_rank") > 1),
                F.array(F.lit("duplicate_snapshot")),
            ).otherwise(F.col("dq_reasons")),
        )
        .drop("_is_valid", "_dup_rank")
    )


def untracked_changes(valid_df: DataFrame) -> DataFrame:
    """Valid snapshots where an untracked attribute changed but no tracked attribute did.

    The history doesn't keep such a change: the version keeps the untracked values of its
    first snapshot. Compared with the employee's previous valid snapshot, over all dates.
    """
    untracked = F.struct(
        F.col("full_name"),
        F.col("seniority_level"),
        F.col("work_mode"),
        F.col("_distance").alias("distance_km"),
        F.col("manager_id"),
        F.col("_hire_date").alias("hire_date"),
        F.col("_last_promotion_date").alias("last_promotion_date"),
    )
    by_emp = Window.partitionBy("emp_id").orderBy("_snapshot_date")
    return (
        valid_df.withColumn("_untracked_hash", F.sha2(F.to_json(untracked), 256))
        .withColumn("_prev_untracked", F.lag("_untracked_hash").over(by_emp))
        .withColumn("_prev_tracked", F.lag("_attr_hash").over(by_emp))
        .filter(
            (F.col("_prev_untracked") != F.col("_untracked_hash"))
            & (F.col("_prev_tracked") == F.col("_attr_hash"))
        )
    )


def build_scd2(valid_df: DataFrame) -> DataFrame:
    """Collapse valid daily snapshots into SCD2 versions (closed intervals)."""
    snapshots = valid_df.select(
        "emp_id",
        "full_name",
        "department",
        "role",
        "seniority_level",
        F.col("_rate").alias("hourly_rate_eur"),
        F.col("_hire_date").alias("hire_date"),
        F.col("_last_promotion_date").alias("last_promotion_date"),
        "work_mode",
        F.col("_distance").alias("distance_km"),
        "manager_id",
        F.col("_active").alias("is_active"),
        F.col("_termination_date").alias("termination_date"),
        "churn_type",
        F.col("_snapshot_date").alias("snapshot_date"),
        F.col(BATCH_DATE_COL).alias("_source_batch_date"),
        "_attr_hash",
    )

    # `valid_df` has at most one row per (emp_id, snapshot_date): duplicates were
    # quarantined in `validate_snapshots`.
    by_emp = Window.partitionBy("emp_id").orderBy("snapshot_date")
    changes = snapshots.withColumn("_prev_hash", F.lag("_attr_hash").over(by_emp)).filter(
        F.col("_prev_hash").isNull() | (F.col("_prev_hash") != F.col("_attr_hash"))
    )

    next_from = F.lead("snapshot_date").over(Window.partitionBy("emp_id").orderBy("snapshot_date"))
    return (
        changes.withColumn("valid_from", F.col("snapshot_date"))
        .withColumn(
            "valid_to",
            F.coalesce(F.date_sub(next_from, 1), F.to_date(F.lit(OPEN_END_DATE))),
        )
        .withColumn("is_current", F.col("valid_to") == F.to_date(F.lit(OPEN_END_DATE)))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(*[f.name for f in SILVER_EMPLOYEES_SCD2_SCHEMA.fields])
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `silver/silver_employees_scd2`; return version / quarantine counts."""
    batch_date = validate_batch_date(batch_date)
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(lakehouse, "bronze", "employees")
    silver_path = join_path(lakehouse, "silver", TABLE_NAME)
    quarantine_path = join_path(lakehouse, "silver_quarantine", "employees")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    bronze_df = spark.read.format("delta").load(bronze_path)
    evaluated = validate_snapshots(bronze_df).cache()
    scd2 = build_scd2(evaluated.filter(F.size("dq_reasons") == 0)).cache()
    try:
        # The history is rebuilt from all Bronze dates, so the quarantine is too: every
        # snapshot row left out of the history has a quarantine row in the same commit, for
        # every `_batch_date` (still partitioned by `_batch_date`). Values are the Bronze
        # strings after trimming (blank -> NULL); the untouched raw row stays in Bronze.
        quarantine = evaluated.filter(F.size("dq_reasons") > 0).select(
            *bronze_df.columns, "dq_reasons"
        )
        (
            quarantine.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy(BATCH_DATE_COL)
            .save(quarantine_path)
        )
        # The ratio check stays scoped to the run's own batch.
        batch_rows = evaluated.filter(F.col(BATCH_DATE_COL) == F.to_date(F.lit(batch_date)))
        batch_total = batch_rows.count()
        quarantine_count = batch_rows.filter(F.size("dq_reasons") > 0).count()
        lost_changes = (
            untracked_changes(evaluated.filter(F.size("dq_reasons") == 0))
            .filter(F.col(BATCH_DATE_COL) == F.to_date(F.lit(batch_date)))
            .count()
        )

        # The history uses every Bronze date, so reconcile all of Bronze, not just this batch.
        # Bronze is counted on its own, and valid / quarantined separately: a row with NULL
        # `dq_reasons` would be in neither.
        bronze_total = bronze_df.count()
        valid_total = evaluated.filter(F.size("dq_reasons") == 0).count()
        quarantined_total = quarantine.count()

        common = dict(run_id=resolved_run_id, batch_date=batch_date, layer="silver")
        results = [
            check_rate(
                abs(bronze_total - valid_total - quarantined_total),
                bronze_total,
                check_name="row_reconciliation",
                severity="ERROR",
                table_name=TABLE_NAME,
                **common,
            ),
            check_expected_schema(
                scd2, SILVER_EMPLOYEES_SCD2_SCHEMA, table_name=TABLE_NAME, **common
            ),
            check_not_null(scd2, "emp_id", table_name=TABLE_NAME, **common),
            check_unique_key(scd2, ["emp_id", "valid_from"], table_name=TABLE_NAME, **common),
            check_scd2_no_overlaps(scd2, table_name=TABLE_NAME, **common),
            check_scd2_single_current(scd2, table_name=TABLE_NAME, **common),
            row_count_record(scd2, table_name=TABLE_NAME, **common),
            check_quarantine_ratio(
                batch_total - quarantine_count,
                quarantine_count,
                table_name=TABLE_NAME,
                **common,
            ),
            check_rate(
                lost_changes,
                batch_total - quarantine_count,
                check_name="untracked_attribute_changed",
                table_name=TABLE_NAME,
                **common,
            ),
        ]
        write_audit_results(spark, results, audit_path)
        enforce_dq_gate(results)  # raises before publishing a broken history

        scd2.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            silver_path
        )
        counts = {
            "versions": scd2.count(),
            "current": scd2.filter("is_current").count(),
            "quarantined_batch_rows": quarantine_count,
        }
        logger.info("silver_employees_scd2 batch_date=%s: %s", batch_date, counts)
        return counts
    finally:
        scd2.unpersist()
        evaluated.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_employees_scd2.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-employees-scd2")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"silver_employees_scd2 batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
