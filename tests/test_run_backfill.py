"""Backfill runner: which dates run, in which order, and what happens after a failure."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from spark_jobs import run_backfill as backfill

DAG = Path(__file__).resolve().parents[1] / "dags" / "medallion_daily_dag.py"


def test_finished_dates_are_skipped_and_runs_can_be_split(tmp_path: Path) -> None:
    done = tmp_path / "_backfill" / "done.csv"
    assert backfill.read_done(done) == set()
    backfill._append(done, "2026-01-30", 12, "now")
    backfill._append(done, "2026-01-31", 12, "now")
    finished = backfill.read_done(done)
    days = backfill.pending_dates("2026-01-30", "2026-02-03", finished)
    assert days == ["2026-02-01", "2026-02-02", "2026-02-03"]
    assert backfill.pending_dates("2026-01-30", "2026-02-03", finished, 2) == days[:2]
    with pytest.raises(ValueError, match="before start date"):
        backfill.pending_dates("2026-02-03", "2026-01-30", set())


def test_a_failed_step_stops_the_run(tmp_path: Path) -> None:
    ran = []

    def fail() -> None:
        raise RuntimeError("gate")

    steps = [("a", lambda: ran.append("a")), ("gate", fail), ("b", lambda: ran.append("b"))]
    with pytest.raises(RuntimeError, match="gate"):
        backfill.run_steps(steps, "2026-01-01", tmp_path / "timings.csv")
    assert ran == ["a"]
    assert (tmp_path / "timings.csv").read_text().startswith("2026-01-01,a,")


@pytest.mark.skipif(not DAG.is_file(), reason="the Spark container does not mount dags/")
def test_runs_every_job_of_the_dag() -> None:
    """A job wired in the DAG but missing here would leave its table out of the backfill.

    Building the steps also fails if a job has no entry point.
    """
    dag = DAG.read_text(encoding="utf-8")
    wired = set(re.findall(r'"(?:silver|gold)/(\w+)\.py"', dag))
    wired |= {f"build_{n}" for n in re.findall(r'^ {12}"(\w+)",$', dag, re.M)}
    steps = backfill.daily_steps(None, "2026-01-01", None, "x", "r")
    steps += backfill.gold_steps(None, "2026-01-01", "x", "r")
    names = [name for name, _ in steps]
    assert wired and wired == {n for n in names if n.startswith(("transform_", "build_"))}

    position = {name: i for i, name in enumerate(names)}
    for first, then in [
        ("ingest_crm_surveys", "dq_bronze_gate"),
        ("dq_bronze_gate", "transform_clients"),
        ("transform_clients", "transform_projects"),
        ("transform_clients", "transform_crm_events"),
        ("transform_projects", "transform_timesheets"),
        ("transform_projects", "transform_invoices_expenses"),
        ("transform_employees_scd2", "transform_timesheets"),
        ("transform_employees_scd2", "transform_surveys"),
        ("transform_fx_rates", "transform_invoices_expenses"),
        ("transform_surveys", "dq_silver_gate"),
        ("dq_silver_gate", "build_project_profitability"),
        ("build_survey_comments", "dq_gold_gate"),
    ]:
        assert position[first] < position[then], (first, then)


def test_every_step_calls_its_job_with_the_right_arguments(monkeypatch) -> None:
    """Swapped or missing arguments would write the wrong date, folder or run id."""
    calls: dict[str, tuple] = {}

    def recorder(name: str):
        return lambda *args: calls.__setitem__(name, args)

    monkeypatch.setattr(backfill, "ingest_clients", recorder("ingest_clients"))
    for job in (*backfill.BRONZE, *backfill.SILVER, *backfill.GOLD, backfill.dq_bronze_gate):
        name = "transform_clients" if job is backfill.transform_clients else "run"
        monkeypatch.setattr(job, name, recorder(backfill._name(job)))
    monkeypatch.setattr(
        backfill.dq_layer_gate,
        "run",
        lambda s, layer, *a: calls.__setitem__(f"dq_{layer}_gate", (s, *a)),
    )

    spark, day, landing, root, run_id = object(), "2026-01-05", "/landing", "/lh", "r1"
    steps = backfill.daily_steps(spark, day, landing, root, run_id)
    steps += backfill.gold_steps(spark, day, root, run_id)
    for _, job in steps:
        job()

    assert set(calls) == {name for name, _ in steps}
    for name, args in calls.items():
        if name.startswith("ingest_"):
            assert args == (spark, day, landing, root), name
        else:  # Silver, Gold and the gates
            assert args == (spark, day, root, run_id), name


@pytest.fixture
def run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Run `main()` without Spark; returns the steps of the call. `fail` is a step that fails."""

    class Spark:
        sparkContext = type("Context", (), {"setLogLevel": staticmethod(lambda level: None)})

        def stop(self) -> None:
            pass

    def call(start: str, end: str, *options: str, fail: str = "", missing: str = "") -> list[str]:
        ran: list[str] = []

        def step(name: str):
            def job() -> None:
                ran.append(name)
                if name == fail:
                    raise RuntimeError(name)

            return (name, job)

        monkeypatch.setattr(backfill, "get_spark_session", lambda *a, **k: Spark())
        monkeypatch.setattr(backfill, "missing_files", lambda d, _: [d] if d == missing else [])
        monkeypatch.setattr(backfill, "daily_steps", lambda s, day, *_: [step(day)])
        monkeypatch.setattr(backfill, "gold_steps", lambda s, day, *_: [step(f"gold {day}")])
        argv = ["x", "--start-date", start, "--end-date", end, "--lakehouse-root", str(tmp_path)]
        monkeypatch.setattr("sys.argv", [*argv, *options])
        try:
            backfill.main()
        except RuntimeError:
            ran.append("stopped")
        return ran

    return call


D1, D2, D3 = "2026-01-01", "2026-01-02", "2026-01-03"


def test_gold_runs_after_the_last_date_of_each_call(run) -> None:
    assert run(D1, D3, "--max-days", "2") == [D1, D2, f"gold {D2}"]
    assert run(D1, D3, "--max-days", "2") == [D3, f"gold {D3}"]
    assert run(D1, D3) == []


def test_gold_every_day(run) -> None:
    assert run(D1, D2, "--gold-every-day") == [D1, f"gold {D1}", D2, f"gold {D2}"]


@pytest.mark.parametrize("fail", [D2, f"gold {D2}"])
def test_a_failed_date_runs_again_with_gold(run, fail: str) -> None:
    assert run(D1, D2, fail=fail)[-2:] == [fail, "stopped"]
    assert run(D1, D2) == [D2, f"gold {D2}"]


def test_gaps_and_missing_files_stop_before_the_first_date(run) -> None:
    with pytest.raises(SystemExit, match="1 landing files are missing, first: 2026-01-03"):
        run(D1, D3, missing=D3)
    assert run(D1, D1) == [D1, f"gold {D1}"]  # nothing ran in the call above
    with pytest.raises(SystemExit, match="2026-01-02 is not finished yet"):
        run(D3, D3)
