"""Landing-file rules of the `sense_landing_files` task (no Spark, no Airflow needed)."""

from __future__ import annotations

from spark_jobs.common.landing import landing_ready, missing_files, required_files

THURSDAY, SATURDAY = "2026-01-08", "2026-01-10"


def _deliver(root, batch_date, skip=()):
    for f in required_files(batch_date):
        if f not in skip:
            path = root / f
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()


def test_fx_rates_needed_on_weekdays_only():
    fx = "fx_rates/date={}/part-000.json"
    assert fx.format(THURSDAY) in required_files(THURSDAY)
    assert fx.format(SATURDAY) not in required_files(SATURDAY)


def test_surveys_are_never_waited_for():
    assert not any("employee_surveys" in f for f in required_files("2026-01-09"))


def test_ready_only_when_every_file_of_that_date_is_there(tmp_path):
    late = f"timesheets/date={THURSDAY}/part-000.parquet"
    _deliver(tmp_path, THURSDAY, skip=(late,))
    assert missing_files(THURSDAY, str(tmp_path)) == [late]
    assert not landing_ready(THURSDAY, str(tmp_path))

    _deliver(tmp_path, THURSDAY)
    assert landing_ready(THURSDAY, str(tmp_path))
    assert not landing_ready(SATURDAY, str(tmp_path))  # files of another date do not count
