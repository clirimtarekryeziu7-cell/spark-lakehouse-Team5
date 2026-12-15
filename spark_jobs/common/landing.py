"""Which landing files a batch date needs before the pipeline may start (no Spark import).

Used by the `sense_landing_files` sensor. Same rules as the Bronze jobs and `dq_bronze_gate`:
- full-load files are always needed;
- five daily datasets are needed every day, `fx_rates` on weekdays only;
- `employee_surveys` only arrives on survey-wave dates, so a missing file is never waited for.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

FULL_LOAD_FILES = (
    "clients/clients.csv",
    "projects/projects.csv",
    "survey_questions/survey_questions.json",
)
DAILY_FILES = {
    "employees": "part-000.csv",
    "timesheets": "part-000.parquet",
    "invoices": "part-000.jsonl",
    "expenses": "part-000.csv",
    "crm_events": "part-000.jsonl",
}
WEEKDAY_FILES = {"fx_rates": "part-000.json"}


def required_files(batch_date: str) -> list[str]:
    """Paths (relative to the landing root) that must exist for `batch_date`."""
    daily = dict(DAILY_FILES)
    if date.fromisoformat(batch_date).weekday() < 5:
        daily |= WEEKDAY_FILES
    return [
        *FULL_LOAD_FILES,
        *(f"{table}/date={batch_date}/{name}" for table, name in daily.items()),
    ]


def missing_files(batch_date: str, landing_root: str | None = None) -> list[str]:
    """Required files that are not there yet."""
    # The sensor runs in the Airflow scheduler, without Spark, so it cannot use the Spark helpers.
    root = Path(landing_root or os.getenv("LANDING_ROOT", "./data/landing"))
    return [f for f in required_files(batch_date) if not (root / f).is_file()]


def landing_ready(batch_date: str, landing_root: str | None = None) -> bool:
    """Sensor callable: True once every required file is there; prints what is missing."""
    missing = missing_files(batch_date, landing_root)
    if missing:
        print(f"batch_date={batch_date}: waiting for {len(missing)} landing file(s): {missing}")
    return not missing
