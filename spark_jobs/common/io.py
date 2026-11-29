"""Shared Bronze/Silver I/O helpers: landing paths, metadata columns, idempotent Delta writes.

All Bronze jobs use these so every table gets identical technical metadata and the same
re-run semantics:

- Daily tables are partitioned by `_batch_date`; a run replaces exactly that partition in one
  atomic `replaceWhere` commit (`replace_partition`), so re-running a `batch_date` never
  duplicates rows. Silver and quarantine tables reuse the same helper.
- If the landing file for an optional daily table is absent (weekend `fx_rates`, non-wave
  `employee_surveys`), the job skips it and leaves Bronze untouched. Bronze is the raw safety
  net, so a missing or wiped landing file must never erase history; if Bronze already holds
  that date, a warning is logged for someone to investigate. A missing mandatory file fails
  the job.
- Full-load tables overwrite the whole snapshot.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.common.spark_session import join_path

logger = logging.getLogger(__name__)

BATCH_DATE_COL = "_batch_date"
CORRUPT_RECORD_COL = "_corrupt_record"


def string_schema(*names: str, corrupt_record: bool = False) -> StructType:
    """All-string schema for lossless Bronze reads of text formats (typing happens in Silver).

    With `corrupt_record=True`, malformed JSON/CSV records are kept in `_corrupt_record`
    instead of being dropped.
    """
    fields = [StructField(n, StringType(), nullable=True) for n in names]
    if corrupt_record:
        fields.append(StructField(CORRUPT_RECORD_COL, StringType(), nullable=True))
    return StructType(fields)


def landing_partition_path(landing_root: str, dataset: str, batch_date: str, filename: str) -> str:
    """Return `<landing_root>/<dataset>/date=<batch_date>/<filename>`."""
    return join_path(landing_root, dataset, f"date={batch_date}", filename)


def path_exists(spark: SparkSession, path: str) -> bool:
    """Check existence through Hadoop FS so it works for local paths and s3a:// URIs alike."""
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(fs.exists(hadoop_path))


def add_bronze_metadata(df: DataFrame, batch_date: str) -> DataFrame:
    """Append the standard Bronze technical columns."""
    return (
        df.withColumn(BATCH_DATE_COL, F.to_date(F.lit(validate_batch_date(batch_date))))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


def validate_batch_date(batch_date: str) -> str:
    """Return `batch_date` if it is a valid ISO `YYYY-MM-DD` date, else raise `ValueError`.

    Called before the value is embedded in any SQL predicate.
    """
    return date.fromisoformat(batch_date).isoformat()


def partition_predicate(batch_date: str, column: str = BATCH_DATE_COL) -> str:
    """SQL predicate selecting one date partition, e.g. `_batch_date = DATE '2026-01-05'`."""
    return f"{column} = DATE '{validate_batch_date(batch_date)}'"


def replace_partition(
    spark: SparkSession, df: DataFrame, target_path: str, batch_date: str
) -> None:
    """Atomically replace the `_batch_date` partition of a Delta table with `df`.

    A single `overwrite` + `replaceWhere` commit, so a crash never leaves the partition half
    written. An empty `df` clears the partition. Used for Bronze, Silver and quarantine tables.
    """
    writer = df.write.format("delta").partitionBy(BATCH_DATE_COL)
    if DeltaTable.isDeltaTable(spark, target_path):
        writer.mode("overwrite").option("replaceWhere", partition_predicate(batch_date)).save(
            target_path
        )
    else:
        writer.mode("overwrite").save(target_path)


def delete_partition(
    spark: SparkSession, target_path: str, batch_date: str, column: str = BATCH_DATE_COL
) -> None:
    """Remove a stale partition (no-op if the table does not exist yet)."""
    if DeltaTable.isDeltaTable(spark, target_path):
        DeltaTable.forPath(spark, target_path).delete(partition_predicate(batch_date, column))


def write_full_load(df: DataFrame, target_path: str) -> None:
    """Overwrite a full-load snapshot table."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)


def count_partition(spark: SparkSession, target_path: str, batch_date: str) -> int:
    """Row count of one `_batch_date` partition (0 if the table does not exist)."""
    if not DeltaTable.isDeltaTable(spark, target_path):
        return 0
    return (
        spark.read.format("delta").load(target_path).where(partition_predicate(batch_date)).count()
    )


def ingest_daily_file(
    spark: SparkSession,
    *,
    dataset: str,
    filename: str,
    read_fn: Callable[[str], DataFrame],
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
    required: bool = True,
    weekdays_only: bool = False,
) -> int:
    """Ingest one daily landing file into `bronze/<dataset>`; return rows in the partition.

    `required=False` marks datasets with legitimate gaps (weekend `fx_rates`, non-wave
    `employee_surveys`): a missing file is skipped and any existing Bronze partition for
    that date is kept (with a warning, since that means the landing file disappeared).
    A missing required file raises `FileNotFoundError`.

    `weekdays_only=True` (for `fx_rates`) logs a WARNING when the file is missing on a
    weekday. The job still continues; the Bronze DQ gate's `non_empty_partition` (ERROR)
    is what stops the pipeline, so the failure is recorded in `dq_audit_results`.
    """
    batch_date = validate_batch_date(batch_date)
    source_path = landing_partition_path(landing_root, dataset, batch_date, filename)
    target_path = join_path(lakehouse_root, "bronze", dataset)

    if not path_exists(spark, source_path):
        if required:
            raise FileNotFoundError(f"Missing required landing file: {source_path}")
        existing = count_partition(spark, target_path, batch_date)
        if existing:
            logger.warning(
                "No %s landing file for batch_date=%s, but Bronze already holds %d rows for that "
                "date; keeping them. Investigate the Landing Zone (see runbook).",
                dataset,
                batch_date,
                existing,
            )
        elif weekdays_only and date.fromisoformat(batch_date).weekday() < 5:
            logger.warning(
                "No %s landing file for weekday batch_date=%s (expected Mon-Fri). Skipping "
                "ingest; the Bronze DQ gate will fail this date.",
                dataset,
                batch_date,
            )
        else:
            logger.info(
                "No %s file for batch_date=%s; skipping (expected gap).", dataset, batch_date
            )
        return existing

    bronze_df = add_bronze_metadata(read_fn(source_path), batch_date)
    replace_partition(spark, bronze_df, target_path, batch_date)
    return count_partition(spark, target_path, batch_date)


def ingest_full_load_file(
    spark: SparkSession,
    *,
    dataset: str,
    relative_path: str,
    read_fn: Callable[[str], DataFrame],
    batch_date: str,
    landing_root: str,
    lakehouse_root: str,
) -> int:
    """Ingest a full-load landing file into `bronze/<dataset>` (snapshot overwrite)."""
    batch_date = validate_batch_date(batch_date)
    source_path = join_path(landing_root, dataset, relative_path)
    target_path = join_path(lakehouse_root, "bronze", dataset)
    if not path_exists(spark, source_path):
        raise FileNotFoundError(f"Missing full-load landing file: {source_path}")

    write_full_load(add_bronze_metadata(read_fn(source_path), batch_date), target_path)
    return spark.read.format("delta").load(target_path).count()
