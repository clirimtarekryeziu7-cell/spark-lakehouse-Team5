from pyspark.sql import Row

from spark_jobs.silver.transform_fx_rates import build_fx_rates_daily


def test_saturday_takes_friday_rate(spark):
    bronze = spark.createDataFrame(
        [Row(rate_date="2026-01-02", currency_from="EUR", currency_to="USD", rate="1.10")]
    )
    out = build_fx_rates_daily(bronze, "2026-01-03").collect()
    assert len(out) == 1
    row = out[0]
    assert row["rate"] == 1.10
    assert str(row["rate_source_date"]) == "2026-01-02"
    assert row["is_forward_filled"] is True


def test_weekday_keeps_its_own_rate(spark):
    bronze = spark.createDataFrame(
        [Row(rate_date="2026-01-05", currency_from="EUR", currency_to="USD", rate="1.12")]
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
            Row(rate_date="2026-01-02", currency_from="EUR", currency_to="USD", rate="1.10"),
            Row(rate_date="2026-01-02", currency_from="USD", currency_to="EUR", rate="0.91"),
        ]
    )
    out = build_fx_rates_daily(bronze, "2026-01-03").collect()
    assert len(out) == 2
    assert all(row["rate"] is not None for row in out)


def test_rerun_gives_same_rows(spark):
    bronze = spark.createDataFrame(
        [Row(rate_date="2026-01-02", currency_from="EUR", currency_to="USD", rate="1.10")]
    )
    first = build_fx_rates_daily(bronze, "2026-01-03").collect()
    second = build_fx_rates_daily(bronze, "2026-01-03").collect()
    assert first == second
