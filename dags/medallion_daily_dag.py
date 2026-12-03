"""Parameterized daily Medallion Lakehouse DAG skeleton.

Reference pipeline (`clients` Bronze -> Silver) is wired end-to-end.
Remaining domain tasks, DQ gates, Gold marts, and reporting refresh are
scaffolded as `EmptyOperator` TODO placeholders matching the dependency graph
in `docs/STUDENT_ASSIGNMENT.md` (Section 4.4).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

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


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Parameterized daily Medallion Lakehouse pipeline (starter scaffold)",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    # TODO (Student Deliverable): Extend landing file checks to validate daily batch
    # partitions for `employees`, `timesheets`, `invoices`, `expenses`, `crm_events`,
    # and weekday-only `fx_rates` (skipping Saturdays/Sundays).
    sense_landing_files = BashOperator(
        task_id="sense_landing_files",
        bash_command=(
            'test -f "${LANDING_ROOT:-/opt/workspace/data/landing}/clients/clients.csv" '
            '|| { echo "Missing clients.csv in LANDING_ROOT"; exit 1; }'
        ),
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        # One parallel spark-submit per domain; each job is idempotent per `batch_date`.
        for job in (
            "ingest_clients",
            "ingest_reference",
            "ingest_hr",
            "ingest_finance",
            "ingest_crm_surveys",
        ):
            BashOperator(
                task_id=job,
                bash_command=(
                    'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                    f'/opt/workspace/spark_jobs/bronze/{job}.py --batch-date "{{{{ ds }}}}"'
                ),
            )

    # TODO: Wire Bronze DQ gate validating mandatory daily partitions & row counts.
    dq_bronze_gate = EmptyOperator(task_id="dq_bronze_gate")

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions & FX rates
        transform_clients = BashOperator(
            task_id="transform_clients",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_clients.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # TODO: Replace placeholders with actual Silver PySpark tasks.
        transform_employees_scd2_todo = EmptyOperator(task_id="transform_employees_scd2_todo")
        transform_fx_rates_todo = EmptyOperator(task_id="transform_fx_rates_todo")

        # Facts & Surveys (depend on conformed dimensions / FX rates)
        transform_timesheets_todo = EmptyOperator(task_id="transform_timesheets_todo")
        transform_invoices_expenses_todo = EmptyOperator(task_id="transform_invoices_expenses_todo")
        transform_crm_events_todo = EmptyOperator(task_id="transform_crm_events_todo")
        transform_surveys_todo = EmptyOperator(task_id="transform_surveys_todo")

        transform_employees_scd2_todo >> transform_timesheets_todo
        transform_fx_rates_todo >> transform_invoices_expenses_todo
        transform_clients >> transform_crm_events_todo

    # TODO: Wire Silver DQ gate (SCD2 no-overlap, zero NULL EUR amounts, quarantine warn ratio).
    dq_silver_gate = EmptyOperator(task_id="dq_silver_gate")

    with TaskGroup(group_id="gold_marts") as gold_marts:
        # Independent marts read only Silver, so they run in parallel. Each job is idempotent
        # per `batch_date` (partition replace / full rebuild) and raises on a failed hard
        # Gold DQ check, which fails its task.
        for job in (
            "build_project_profitability",
            "build_department_finance",
            "build_client_engagement",
            "build_hr_enps_analytics",
            "build_employee_churn_features",
        ):
            BashOperator(
                task_id=job,
                bash_command=(
                    'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                    f"/opt/workspace/spark_jobs/gold/{job}.py "
                    '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
                ),
            )

    # TODO: Wire Gold DQ gate validating Gold mart schemas, primary keys & KPI sanity bounds.
    dq_gold_gate = EmptyOperator(task_id="dq_gold_gate")

    # TODO: Implement reporting cache/view refresh or verification check if applicable.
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
