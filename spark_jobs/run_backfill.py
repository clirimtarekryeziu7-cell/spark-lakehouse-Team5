"""Run the daily pipeline for a range of dates in one Spark session (runbook section 4).

Airflow starts Spark once per task, which is most of the time of a day. This runner calls the same
`run()` functions in the same order as `dags/medallion_daily_dag.py`, with the same DQ gates, and
stops at the first failed job or gate.

- Gold marts are rebuilt from all of Silver, so only the last build counts. They are built after
  the last date of a call (`--gold-every-day` for every date, like the DAG). The other dates have no
  Gold rows in `dq_audit_results`. Churn features for wave 2 stay a manual job.
- Every finished date is added to `<lakehouse>/_backfill/done.csv`. Run the same command again to
  continue after a stop: finished dates are skipped, and the date that was interrupted starts again
  (all jobs replace their own date). `--max-days 10` stops after 10 dates, to run in parts.
- Dates run in order without gaps, because weekend FX rates and the employee history build on the
  days before. To run a finished date again, use Airflow.
- `<lakehouse>/_backfill/timings.csv` has the seconds per job.

Do not run it while Airflow or another job writes to the same lakehouse.

    SPARK_MASTER_URL='local[4]' python3 spark_jobs/run_backfill.py \
        --start-date 2026-01-01 --end-date 2026-07-19 --max-days 10
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from spark_jobs.bronze import (
    dq_bronze_gate,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common import dq_layer_gate
from spark_jobs.common.landing import missing_files
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_attrition,
    build_hr_enps_analytics,
    build_project_profitability,
    build_survey_comments,
)
from spark_jobs.silver import (
    transform_clients,
    transform_crm_events,
    transform_employees_scd2,
    transform_fx_rates,
    transform_invoices_expenses,
    transform_projects,
    transform_surveys,
    transform_timesheets,
)

BRONZE = (ingest_reference, ingest_hr, ingest_finance, ingest_crm_surveys)
# In an order that respects the dependencies of the DAG.
SILVER = (
    transform_clients,
    transform_projects,
    transform_employees_scd2,
    transform_fx_rates,
    transform_timesheets,
    transform_invoices_expenses,
    transform_crm_events,
    transform_surveys,
)
GOLD = (
    build_project_profitability,
    build_department_finance,
    build_client_engagement,
    build_hr_enps_analytics,
    build_employee_churn_features,
    build_hr_attrition,
    build_survey_comments,
)

Step = tuple[str, Callable[[], object]]


def _name(job) -> str:
    return job.__name__.rsplit(".", 1)[-1]


def _run(job) -> Callable:
    """The job's entry point; `transform_clients` has no `run()`."""
    return job.transform_clients if job is transform_clients else job.run


def daily_steps(spark: SparkSession, day: str, landing: str | None, root: str, run_id: str):
    """Bronze and Silver of one date, each followed by its gate."""
    steps: list[Step] = [("ingest_clients", lambda: ingest_clients(spark, day, landing, root))]
    steps += [(_name(j), lambda f=_run(j): f(spark, day, landing, root)) for j in BRONZE]
    steps += [("dq_bronze_gate", lambda: dq_bronze_gate.run(spark, day, root, run_id))]
    steps += [(_name(j), lambda f=_run(j): f(spark, day, root, run_id)) for j in SILVER]
    steps += [("dq_silver_gate", lambda: dq_layer_gate.run(spark, "silver", day, root, run_id))]
    return steps


def gold_steps(spark: SparkSession, day: str, root: str, run_id: str) -> list[Step]:
    """All Gold marts and their gate."""
    steps: list[Step] = [(_name(j), lambda f=_run(j): f(spark, day, root, run_id)) for j in GOLD]
    return [*steps, ("dq_gold_gate", lambda: dq_layer_gate.run(spark, "gold", day, root, run_id))]


def pending_dates(start: str, end: str, done: set[str], max_days: int | None = None) -> list[str]:
    """Dates of the range that still have to run, in order."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if last < first:
        raise ValueError(f"end date {end} is before start date {start}")
    days = [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]
    return [d for d in days if d not in done][:max_days]


def check_dates(days: list[str], done: set[str], landing: str | None) -> None:
    """Stop before Spark starts if the first date leaves a gap or landing files are missing."""
    before = (date.fromisoformat(days[0]) - timedelta(days=1)).isoformat()
    if done and before not in done:
        raise SystemExit(f"{before} is not finished yet; start with the date after {max(done)}")
    missing = [f for day in days for f in missing_files(day, landing)]
    if missing:
        raise SystemExit(f"{len(missing)} landing files are missing, first: {missing[0]}")


def read_done(path: Path) -> set[str]:
    if not path.exists():
        return set()
    return {line.split(",")[0] for line in path.read_text().splitlines() if line.strip()}


def _append(path: Path, *values: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(",".join(map(str, values)) + "\n")


def run_steps(steps: list[Step], day: str, timings: Path) -> float:
    """Run the steps in order; an exception (failed job or gate) stops the run."""
    total = 0.0
    for name, step in steps:
        started = time.monotonic()
        step()
        seconds = time.monotonic() - started
        _append(timings, day, name, f"{seconds:.1f}")
        total += seconds
    return total


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the pipeline for a range of dates.")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--landing-root", default=None)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--max-days", type=int, default=None, help="Stop after this many dates.")
    parser.add_argument("--gold-every-day", action="store_true")
    parser.add_argument("--driver-memory", default="4g", help="Spark's default is only 1g.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    root = get_lakehouse_root(args.lakehouse_root)
    if "://" in root:
        raise SystemExit("The progress files need a local lakehouse folder.")
    log = Path(root) / "_backfill"
    done = read_done(log / "done.csv")
    days = pending_dates(args.start_date, args.end_date, done, args.max_days)
    if not days:
        print("Nothing to do: every date of the range is finished.")
        return
    check_dates(days, done, args.landing_root)

    # One event log for thousands of Spark jobs would take several GB.
    conf = {"spark.driver.memory": args.driver_memory, "spark.eventLog.enabled": "false"}
    spark = get_spark_session("backfill", extra_conf=conf)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for i, day in enumerate(days, start=1):
            run_id = f"backfill-runner__{day}"  # not like Airflow's own `backfill__` runs
            steps = daily_steps(spark, day, args.landing_root, root, run_id)
            if args.gold_every_day or i == len(days):
                steps += gold_steps(spark, day, root, run_id)
            seconds = run_steps(steps, day, log / "timings.csv")
            finished = datetime.now(timezone.utc).isoformat(timespec="seconds")
            _append(log / "done.csv", day, f"{seconds:.0f}", finished)
            print(f"BACKFILL {day} done in {seconds:.0f} s ({i} of {len(days)})", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
