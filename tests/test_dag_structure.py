"""DAG loads and runs its tasks in the right order.

Airflow is not a project dependency, so CI skips this file. Run it in the Airflow image,
which needs its database:

    docker compose up -d postgres
    docker compose run --rm --no-deps airflow-scheduler \
        bash -c "pytest -p no:cacheprovider /opt/workspace/tests/test_dag_structure.py"
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

from spark_jobs.common.dq_layer_gate import EXPECTED_TABLES, SURVEY_TABLES  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "dags" if (ROOT / "dags").is_dir() else Path("/opt/airflow/dags")


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(str(DAGS), include_examples=False, read_dags_from_db=False)
    assert bag.import_errors == {}
    return bag.dags["medallion_daily_pipeline"]


def _upstream(dag, task_id):
    """Every task that has to finish before `task_id`."""
    return dag.get_task(task_id).get_flat_relative_ids(upstream=True)


@pytest.mark.parametrize(
    "task, needs",
    [
        ("transform_projects", {"transform_clients"}),
        ("transform_crm_events", {"transform_clients"}),
        ("transform_timesheets", {"transform_projects", "transform_employees_scd2"}),
        ("transform_invoices_expenses", {"transform_projects", "transform_fx_rates"}),
        ("transform_surveys", {"transform_employees_scd2"}),
    ],
)
def test_silver_order(dag, task, needs):
    upstream = _upstream(dag, f"silver_transform.{task}")
    assert {f"silver_transform.{t}" for t in needs} <= upstream


def test_each_gate_waits_for_its_whole_layer_and_blocks_the_next(dag):
    layers = ["bronze_ingest", "silver_transform", "gold_marts"]
    gates = ["dq_bronze_gate", "dq_silver_gate", "dq_gold_gate"]
    for i, (layer, gate) in enumerate(zip(layers, gates)):
        tasks = {t for t in dag.task_ids if t.startswith(f"{layer}.")}
        assert tasks and tasks <= _upstream(dag, gate)
        for task in tasks:
            assert set(gates[:i]) | {"sense_landing_files"} <= _upstream(dag, task)
    assert "dq_gold_gate" in _upstream(dag, "refresh_reporting_layer")


def test_every_job_gets_the_logical_date_and_exists(dag):
    for task in dag.tasks:
        command = getattr(task, "bash_command", None)
        if command is None:
            continue
        assert '--batch-date "{{ ds }}"' in command, task.task_id
        script = re.search(r"/opt/workspace/(spark_jobs/\S+\.py)", command).group(1)
        assert (ROOT / script).is_file(), script
        if "ingest_" not in script:
            assert '--run-id "{{ run_id }}"' in command, task.task_id


def test_gold_gate_expects_every_wired_mart(dag):
    wired = {t.label for t in dag.tasks if t.task_id.startswith("gold_marts.")}
    # One task may build more than one table, so the gate may list extra ones.
    assert wired <= set(EXPECTED_TABLES["gold"] + SURVEY_TABLES["gold"])


def test_one_spark_job_at_a_time_with_retries(dag):
    assert (dag.max_active_runs, dag.max_active_tasks, dag.catchup) == (1, 1, False)
    for task in dag.tasks:
        assert task.execution_timeout and task.on_failure_callback
        assert task.retries == (0 if task.task_id == "sense_landing_files" else 1)


def test_gold_waits_for_the_previous_date(dag):
    waits = {t.task_id for t in dag.tasks if t.depends_on_past}
    assert waits == {"dq_silver_gate"}
