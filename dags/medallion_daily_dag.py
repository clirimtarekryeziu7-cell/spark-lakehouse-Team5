"""Daily Medallion Lakehouse DAG: landing files -> Bronze -> Silver -> Gold, a DQ gate per layer.

Every task gets the logical date (`{{ ds }}`) as `--batch-date`, and every job replaces only that
date or rebuilds its whole table, so clearing or re-running a date never adds duplicates.

- One run at a time (`max_active_runs=1`): `silver_employees_scd2` and the Gold marts are rebuilt
  from all dates, so two runs would overwrite each other.
- One Spark job at a time (`max_active_tasks=1`): all Silver and Gold jobs write to
  `dq_audit_results`, and Delta on a shared local folder does not protect against two writers. The
  Docker worker also has only 2 cores, which the first job takes. The graph itself is parallel.
- Keep the DAG paused and use `airflow dags backfill` (runbook section 4): there are no landing
  files for today's date, so a scheduled run would only wait for them and fail.

Still a placeholder: `gold_project_profitability` (PR #11) and `gold_client_engagement`.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

from spark_jobs.common.landing import landing_ready

logger = logging.getLogger(__name__)


def _on_task_failure(context: dict) -> None:
    """Log structured failure context for Airflow task alerts/troubleshooting."""
    ti = context.get("task_instance")
    exc = context.get("exception")
    logger.error(
        "Task failed: dag_id=%s task_id=%s logical_date=%s run_id=%s error=%s",
        getattr(ti, "dag_id", None),
        getattr(ti, "task_id", None),
        context.get("ds"),
        context.get("run_id"),
        exc,
    )


def _spark_job(task_id: str, script: str, *args: str, pass_run_id: bool = True, **kwargs):
    """One PySpark job for the logical date. Bronze ingest jobs write no audit rows: no run id."""
    options = ['--batch-date "{{ ds }}"', *args]
    if pass_run_id:
        options.append('--run-id "{{ run_id }}"')
    return BashOperator(
        task_id=task_id,
        bash_command=(
            'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
            f"/opt/workspace/spark_jobs/{script} {' '.join(options)}"
        ),
        **kwargs,
    )


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}
# A failed check fails again on the same data; one retry is only for Spark or network hiccups.
GATE_ARGS = {"retries": 1}


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Parameterized daily Medallion Lakehouse pipeline",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    # Waits up to 10 minutes for late files. Weekend fx_rates and surveys are not waited for.
    sense_landing_files = PythonSensor(
        task_id="sense_landing_files",
        python_callable=landing_ready,
        op_args=["{{ ds }}"],
        mode="reschedule",
        poke_interval=60,
        timeout=600,
        retries=0,
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        for name in ("clients", "reference", "hr", "finance", "crm_surveys"):
            _spark_job(f"ingest_{name}", f"bronze/ingest_{name}.py", pass_run_id=False)

    dq_bronze_gate = _spark_job("dq_bronze_gate", "bronze/dq_bronze_gate.py", **GATE_ARGS)

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions & FX rates
        transform_clients = _spark_job("transform_clients", "silver/transform_clients.py")
        transform_projects = _spark_job("transform_projects", "silver/transform_projects.py")
        transform_employees_scd2 = _spark_job(
            "transform_employees_scd2", "silver/transform_employees_scd2.py"
        )
        transform_fx_rates = _spark_job("transform_fx_rates", "silver/transform_fx_rates.py")

        # Facts & surveys
        transform_timesheets = _spark_job("transform_timesheets", "silver/transform_timesheets.py")
        transform_invoices_expenses = _spark_job(
            "transform_invoices_expenses", "silver/transform_invoices_expenses.py"
        )
        transform_crm_events = _spark_job("transform_crm_events", "silver/transform_crm_events.py")
        transform_surveys = _spark_job("transform_surveys", "silver/transform_surveys.py")

        # Projects and events are checked against the clients, timesheets and invoices against the
        # projects. Timesheets and surveys look up the employee version valid on their date.
        transform_clients >> [transform_projects, transform_crm_events]
        transform_projects >> [transform_timesheets, transform_invoices_expenses]
        transform_employees_scd2 >> [transform_timesheets, transform_surveys]
        transform_fx_rates >> transform_invoices_expenses

    dq_silver_gate = _spark_job(
        "dq_silver_gate", "common/dq_layer_gate.py", "--layer silver", **GATE_ARGS
    )

    with TaskGroup(group_id="gold_marts") as gold_marts:
        # TODO: Replace placeholders with parallel Gold mart PySpark tasks.
        gold_project_profitability = BashOperator(
            task_id="gold_project_profitability",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/gold/build_project_profitability.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_department_finance = BashOperator(
            task_id="gold_department_finance",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/gold/build_department_finance.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_client_engagement_todo = EmptyOperator(task_id="gold_client_engagement_todo")
        # The four HR marts do nothing before the first survey wave (2026-01-09). Churn features are
        # cut after wave 1; score later waves by hand with `--cutoff-wave 2` (runbook section 4).
        for name in (
            "hr_enps_analytics",
            "employee_churn_features",
            "hr_attrition",
            "survey_comments",
        ):
            _spark_job(f"gold_{name}", f"gold/build_{name}.py")

    dq_gold_gate = _spark_job(
        "dq_gold_gate", "common/dq_layer_gate.py", "--layer gold", **GATE_ARGS
    )

    # Nothing to refresh: the dashboard reads the live Delta tables through DuckDB. This task marks
    # the point from which the new data is checked and visible.
    refresh_reporting_layer = EmptyOperator(task_id="refresh_reporting_layer")

    (
        sense_landing_files
        >> bronze_ingest
        >> dq_bronze_gate
        >> silver_transform
        >> dq_silver_gate
        >> gold_marts
        >> dq_gold_gate
        >> refresh_reporting_layer
    )
