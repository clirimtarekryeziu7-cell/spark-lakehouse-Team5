"""Tests for silver_fx_rates_daily: calendar spine, forward-fill, quarantine, dedup, audit."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import Row

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_fx_rates import (
    build_fx_quarantine,
    build_fx_rates_daily,
    run,
)


def fx_row(rate_date="2026-01-02", pair=("EUR", "USD"), rate="1.10", **extra):
    values = {
        "rate_date": rate_date,
        "currency_from": pair[0],
        "currency_to": pair[1],
        "rate": rate,
        "_ingested_at": f"{rate_date} 10:00:00",
        "_source_file": f"fx_rates_{rate_date}.json",
        "_batch_date": rate_date,
        "_corrupt_record": None,
    }
    values.update(extra)
    return Row(**values)


def bronze(spark, *rows):
    return spark.createDataFrame(
        list(rows),
        "rate_date string, currency_from string, currency_to string, rate string, "
        "_ingested_at string, _source_file string, _batch_date string, _corrupt_record string",
    )


# ---------- forward-fill over the calendar spine ----------


def test_saturday_takes_friday_rate(spark):
    out = build_fx_rates_daily(bronze(spark, fx_row()), "2026-01-03").collect()
    assert len(out) == 1
    assert out[0]["rate"] == 1.10
    assert str(out[0]["rate_source_date"]) == "2026-01-02"
    assert out[0]["is_forward_filled"] is True


def test_weekday_keeps_its_own_rate(spark):
    out = build_fx_rates_daily(bronze(spark, fx_row("2026-01-05", rate="1.12")), "2026-01-05")
    row = out.collect()[0]
    assert (row["rate"], str(row["rate_source_date"]), row["is_forward_filled"]) == (
        1.12,
        "2026-01-05",
        False,
    )


def test_every_pair_gets_a_rate(spark):
    rows = bronze(spark, fx_row(), fx_row(pair=("USD", "EUR"), rate="0.91"))
    out = build_fx_rates_daily(rows, "2026-01-03").collect()
    assert len(out) == 2
    assert all(row["rate"] is not None for row in out)


def test_future_rates_are_not_used(spark):
    rows = bronze(spark, fx_row(), fx_row("2026-01-05", rate="9.99"))
    out = build_fx_rates_daily(rows, "2026-01-03").collect()
    assert out[0]["rate"] == 1.10


def test_rerun_gives_same_rows(spark):
    rows = bronze(spark, fx_row())
    assert (
        build_fx_rates_daily(rows, "2026-01-03").collect()
        == build_fx_rates_daily(rows, "2026-01-03").collect()
    )


# ---------- dedup ----------


def test_latest_ingest_wins_for_same_day(spark):
    rows = bronze(
        spark,
        fx_row(rate="1.05", _ingested_at="2026-01-02 08:00:00"),
        fx_row(rate="1.10", _ingested_at="2026-01-02 10:00:00"),
    )
    out = build_fx_rates_daily(rows, "2026-01-03").collect()
    assert len(out) == 1
    assert out[0]["rate"] == 1.10


def test_same_file_copies_pick_the_same_rate_every_time(spark):
    first = bronze(spark, fx_row(rate="1.05"), fx_row(rate="1.10"))
    second = bronze(spark, fx_row(rate="1.10"), fx_row(rate="1.05"))
    assert (
        build_fx_rates_daily(first, "2026-01-02").collect()[0]["rate"]
        == build_fx_rates_daily(second, "2026-01-02").collect()[0]["rate"]
    )


def test_extra_copy_in_the_batch_goes_to_quarantine(spark):
    bad = build_fx_quarantine(bronze(spark, fx_row(rate="1.05"), fx_row(rate="1.10")), "2026-01-02")
    assert [r["dq_reasons"] for r in bad.collect()] == [["duplicate_fx_rate"]]


# ---------- quarantine ----------


def test_non_numeric_rate_goes_to_quarantine(spark):
    bad = build_fx_quarantine(
        bronze(spark, fx_row(), fx_row(pair=("USD", "EUR"), rate="abc")), "2026-01-02"
    )
    assert [r["dq_reasons"] for r in bad.collect()] == [["invalid_rate"]]


def test_zero_rate_goes_to_quarantine(spark):
    bad = build_fx_quarantine(bronze(spark, fx_row(rate="0")), "2026-01-02")
    assert [r["dq_reasons"] for r in bad.collect()] == [["invalid_rate"]]


def test_malformed_row_goes_to_quarantine(spark):
    rows = bronze(
        spark,
        fx_row(),
        fx_row(
            rate_date=None,
            pair=(None, None),
            rate=None,
            _batch_date="2026-01-02",
            _corrupt_record="{not json",
        ),
    )
    bad = build_fx_quarantine(rows, "2026-01-02").collect()
    assert len(bad) == 1
    assert "malformed_record" in bad[0]["dq_reasons"]


def test_bad_weekday_rate_falls_back_to_previous_day_visibly(spark):
    rows = bronze(spark, fx_row("2026-01-02"), fx_row("2026-01-05", rate="abc"))
    row = build_fx_rates_daily(rows, "2026-01-05").collect()[0]
    assert row["rate"] == 1.10
    assert row["is_forward_filled"] is True


# ---------- the whole job against Delta ----------


def _write_bronze(spark, root: str, *rows) -> None:
    df = bronze(spark, *rows).selectExpr(
        "rate_date",
        "currency_from",
        "currency_to",
        "rate",
        "CAST(_ingested_at AS TIMESTAMP) AS _ingested_at",
        "_source_file",
        "CAST(_batch_date AS DATE) AS _batch_date",
        "_corrupt_record",
    )
    df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(
        join_path(root, "bronze", "fx_rates")
    )


def test_run_writes_audit_quarantine_and_is_idempotent(spark, tmp_path: Path):
    root = str(tmp_path)
    _write_bronze(
        spark, root, fx_row("2026-01-05"), fx_row("2026-01-05", pair=("USD", "EUR"), rate="abc")
    )

    run(spark, "2026-01-05", lakehouse_root=root, run_id="run-1")
    counts = run(spark, "2026-01-05", lakehouse_root=root, run_id="run-2")

    def read(*parts):
        return spark.read.format("delta").load(join_path(root, *parts))

    assert counts == {"read": 2, "rows": 1, "quarantined": 1}
    assert read("silver", "silver_fx_rates_daily").count() == 1
    assert read("silver_quarantine", "fx_rates").count() == 1
    audit = {
        r["check_name"]: r
        for r in read("dq", "dq_audit_results")
        .where("table_name = 'silver_fx_rates_daily'")
        .collect()
    }
    assert {r["run_id"] for r in audit.values()} == {"run-2"}
    assert audit["not_null_rate"]["status"] == "PASS"
    assert audit["row_reconciliation"]["status"] == "PASS"
    assert audit["fx_bad_rates"]["status"] == "WARN"
