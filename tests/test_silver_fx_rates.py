from pyspark.sql import Row

from spark_jobs.silver.transform_fx_rates import (
    build_fx_quarantine,
    build_fx_rates_daily,
    run,
)


def test_saturday_takes_friday_rate(spark):
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.10",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
            )
        ]
    )
    out = build_fx_rates_daily(bronze, "2026-01-03").collect()
    assert len(out) == 1
    row = out[0]
    assert row["rate"] == 1.10
    assert str(row["rate_source_date"]) == "2026-01-02"
    assert row["is_forward_filled"] is True


def test_weekday_keeps_its_own_rate(spark):
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-05",
                currency_from="EUR",
                currency_to="USD",
                rate="1.12",
                _ingested_at="2026-01-05 10:00:00",
                _source_file="fx_rates_2026-01-05.csv",
            )
        ]
    )
    out = build_fx_rates_daily(bronze, "2026-01-05").collect()
    assert len(out) == 1
    row = out[0]
    assert row["rate"] == 1.12
    assert str(row["rate_source_date"]) == "2026-01-05"
    assert row["is_forward_filled"] is False


def test_no_null_rates_for_any_pair(spark):
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.10",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
            ),
            Row(
                rate_date="2026-01-02",
                currency_from="USD",
                currency_to="EUR",
                rate="0.91",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
            ),
        ]
    )
    out = build_fx_rates_daily(bronze, "2026-01-03").collect()
    assert len(out) == 2
    assert all(row["rate"] is not None for row in out)


def test_rerun_gives_same_rows(spark):
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.10",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
            )
        ]
    )
    first = build_fx_rates_daily(bronze, "2026-01-03").collect()
    second = build_fx_rates_daily(bronze, "2026-01-03").collect()
    assert first == second


def test_latest_ingest_wins_for_same_day(spark):
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.05",
                _ingested_at="2026-01-02 08:00:00",
                _source_file="fx_rates_old.csv",
            ),
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.10",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_new.csv",
            ),
        ]
    )
    out = build_fx_rates_daily(bronze, "2026-01-03").collect()
    assert len(out) == 1
    assert out[0]["rate"] == 1.10


def test_bad_rate_goes_to_quarantine(spark):
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.10",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
                _batch_date="2026-01-03",
            ),
            Row(
                rate_date="2026-01-02",
                currency_from="USD",
                currency_to="EUR",
                rate="abc",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
                _batch_date="2026-01-03",
            ),
        ]
    )
    bad = build_fx_quarantine(bronze, "2026-01-03").collect()
    assert len(bad) == 1
    assert bad[0]["reason"] == "invalid_rate"


def test_malformed_row_goes_to_quarantine(spark):
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.10",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
                _batch_date="2026-01-03",
                _corrupt_record=None,
            ),
            Row(
                rate_date=None,
                currency_from=None,
                currency_to=None,
                rate=None,
                _ingested_at=None,
                _source_file="fx_rates_2026-01-02.csv",
                _batch_date="2026-01-03",
                _corrupt_record="garbage line",
            ),
        ]
    )
    bad = build_fx_quarantine(bronze, "2026-01-03").collect()
    assert len(bad) == 1
    assert bad[0]["reason"] == "malformed_record"


def test_run_writes_dq_audit_row(spark, tmp_path):
    root = str(tmp_path)
    bronze = spark.createDataFrame(
        [
            Row(
                rate_date="2026-01-02",
                currency_from="EUR",
                currency_to="USD",
                rate="1.10",
                _ingested_at="2026-01-02 10:00:00",
                _source_file="fx_rates_2026-01-02.csv",
                _batch_date="2026-01-03",
            )
        ]
    )
    bronze.write.format("delta").partitionBy("_batch_date").save(f"{root}/bronze/fx_rates")

    run(spark, "2026-01-03", lakehouse_root=root, run_id="test-run")

    audit = spark.read.format("delta").load(f"{root}/dq/dq_audit_results")
    rows = audit.where("table_name = 'silver_fx_rates_daily'").collect()
    assert len(rows) == 1
    assert rows[0]["check_name"] == "not_null_rate"
    assert rows[0]["status"] == "PASS"
