"""Parameterized daily Medallion Lakehouse DAG (Bronze -> Silver -> Gold with DQ gates).

    sense_landing_files
        >> bronze_ingest (5 domain jobs in parallel)
        >> dq_bronze_gate
        >> silver_transform (dimensions & FX -> facts & surveys)
        >> dq_silver_gate
        >> gold_marts (5 marts in parallel)
        >> dq_gold_gate
        >> refresh_reporting_layer

- Every task is parameterized by the logical date (`{{ ds }}` -> `--batch-date`) and passes
  `{{ run_id }}` to the DQ audit, so scheduled runs, manual triggers and
  `airflow dags backfill` all share one code path. Every job is idempotent per batch date.
- `max_active_runs=1`: Silver dimensions (SCD2, FX spine) rebuild from all of Bronze, so
  batch dates must run one at a time, in order (backfills included).
- Spark capacity: the local standalone worker has 2 cores / 2 GB, so each spark-submit takes
  1 core (`--total-executor-cores 1`) and the DAG runs at most 2 tasks at once. Without that cap,
  parallel tasks would starve each other of cores and hit the execution timeout.
- Retries: Spark jobs retry twice (transient cluster/IO errors); DQ gates never retry, since
  a failed data check is deterministic and needs a human, not another attempt.
- `fx_rates` is published on weekdays only, so the sensor does not wait for it on weekends.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)

WORKSPACE = "/opt/workspace"
LANDING_ROOT = os.getenv("LANDING_ROOT", f"{WORKSPACE}/data/landing")
LAKEHOUSE_ROOT = os.getenv("LAKEHOUSE_ROOT", f"{WORKSPACE}/lakehouse")

DAILY_MANDATORY = ("employees", "timesheets", "invoices", "expenses", "crm_events")
WEEKDAY_ONLY = ("fx_rates",)
FULL_LOADS = (
    "clients/clients.csv",
    "projects/projects.csv",
    "survey_questions/survey_questions.json",
)
GOLD_TABLES = (
    "gold_project_profitability",
    "gold_project_summary",
    "gold_department_finance",
    "gold_client_engagement",
    "gold_hr_enps_analytics",
    "gold_hr_enps_drivers",
    "gold_hr_survey_comments",
    "gold_employee_churn_features",
)

# Built only once their inputs exist (first survey wave / churn cut date).
OPTIONAL_GOLD_TABLES = {
    "gold_hr_enps_analytics",
    "gold_hr_enps_drivers",
    "gold_hr_survey_comments",
    "gold_employee_churn_features",
}

SPARK_SUBMIT = (
    'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
    "--total-executor-cores 1 --executor-memory 768m "
)


def _on_task_failure(context: dict) -> None:
    """Log structured failure context for Airflow task alerts/troubleshooting."""
    ti = context.get("task_instance")
    exc = context.get("exception")
    logger.error(
        "Task failed: dag_id=%s task_id=%s logical_date=%s run_id=%s try=%s error=%s",
        getattr(ti, "dag_id", None),
        getattr(ti, "task_id", None),
        context.get("ds"),
        context.get("run_id"),
        getattr(ti, "try_number", None),
        exc,
    )


def spark_task(task_id: str, script: str, *, run_id: bool = True, **kwargs) -> BashOperator:
    """spark-submit a pipeline job for the run's logical date."""
    args = '--batch-date "{{ ds }}"' + (' --run-id "{{ run_id }}"' if run_id else "")
    return BashOperator(
        task_id=task_id,
        bash_command=f"{SPARK_SUBMIT}{WORKSPACE}/{script} {args}",
        **kwargs,
    )


def dq_gate(layer: str) -> BashOperator:
    return BashOperator(
        task_id=f"dq_{layer}_gate",
        bash_command=(
            f"{SPARK_SUBMIT}{WORKSPACE}/dq/gates.py --layer {layer} "
            '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
        ),
        retries=0,
    )


def missing_landing_files(ds: str) -> list[str]:
    """Landing paths required for `ds` that do not exist yet."""
    day = datetime.strptime(ds, "%Y-%m-%d")
    required = [f"{t}/date={ds}" for t in DAILY_MANDATORY]
    if day.weekday() < 5:
        required += [f"{t}/date={ds}" for t in WEEKDAY_ONLY]
    required += list(FULL_LOADS)
    return [p for p in required if not (Path(LANDING_ROOT) / p).exists()]


def _landing_ready(ds: str, **_) -> bool:
    missing = missing_landing_files(ds)
    if missing:
        logger.info("Waiting for landing files for %s: %s", ds, missing)
    return not missing


def _refresh_reporting_layer(ds: str, run_id: str, **_) -> None:
    """Record which Delta version of each Gold table this run published.

    Streamlit reads Gold live through DuckDB `delta_scan`, so there is no cache to rebuild;
    this marker lets the app show "data as of <batch_date>" and fails the run if a Gold table
    the reporting layer depends on is missing.
    """
    versions: dict[str, int] = {}
    for table in GOLD_TABLES:
        log_dir = Path(LAKEHOUSE_ROOT) / "gold" / table / "_delta_log"
        commits = sorted(log_dir.glob("*.json")) if log_dir.exists() else []
        if commits:
            versions[table] = int(commits[-1].stem)
    missing = sorted(set(GOLD_TABLES) - OPTIONAL_GOLD_TABLES - versions.keys())
    if missing:
        raise RuntimeError(f"Gold tables missing for reporting: {missing}")
    marker = Path(LAKEHOUSE_ROOT) / "reporting" / "last_refresh.json"
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(
        json.dumps(
            {
                "batch_date": ds,
                "run_id": run_id,
                "refreshed_at": datetime.now(timezone.utc).isoformat(),
                "gold_table_versions": versions,
            },
            indent=2,
        )
    )
    logger.info("Reporting refresh marker written for %s: %s", ds, versions)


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
    description="Daily Medallion Lakehouse pipeline: Bronze -> Silver -> Gold with DQ gates",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=["lakehouse", "medallion", "spark"],
    doc_md=__doc__,
) as dag:
    sense_landing_files = PythonSensor(
        task_id="sense_landing_files",
        python_callable=_landing_ready,
        op_kwargs={"ds": "{{ ds }}"},
        mode="reschedule",  # frees the worker slot between pokes
        poke_interval=300,
        timeout=6 * 60 * 60,
        retries=0,
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        # One spark-submit per domain; each job is idempotent per `batch_date`.
        for job in (
            "ingest_clients",
            "ingest_reference",
            "ingest_hr",
            "ingest_finance",
            "ingest_crm_surveys",
        ):
            spark_task(job, f"spark_jobs/bronze/{job}.py", run_id=False)

    dq_bronze_gate = dq_gate("bronze")

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions & FX rates
        transform_clients = spark_task(
            "transform_clients", "spark_jobs/silver/transform_clients.py"
        )
        transform_projects = spark_task(
            "transform_projects", "spark_jobs/silver/transform_projects.py"
        )
        transform_fx_rates = spark_task(
            "transform_fx_rates", "spark_jobs/silver/transform_fx_rates.py"
        )
        transform_employees_scd2 = spark_task(
            "transform_employees_scd2", "spark_jobs/silver/transform_employees_scd2.py"
        )
        # Facts & surveys (depend on conformed dimensions / FX rates)
        transform_timesheets = spark_task(
            "transform_timesheets", "spark_jobs/silver/transform_timesheets.py"
        )
        transform_invoices_expenses = spark_task(
            "transform_invoices_expenses", "spark_jobs/silver/transform_invoices_expenses.py"
        )
        transform_crm_events = spark_task(
            "transform_crm_events", "spark_jobs/silver/transform_crm_events.py"
        )
        transform_surveys = spark_task(
            "transform_surveys", "spark_jobs/silver/transform_surveys.py"
        )

        transform_clients >> transform_projects  # project -> client FK check
        transform_clients >> transform_crm_events
        [transform_employees_scd2, transform_projects] >> transform_timesheets
        [transform_fx_rates, transform_projects] >> transform_invoices_expenses
        transform_employees_scd2 >> transform_surveys

    dq_silver_gate = dq_gate("silver")

    with TaskGroup(group_id="gold_marts") as gold_marts:
        for mart in (
            "build_project_profitability",
            "build_department_finance",
            "build_client_engagement",
            "build_hr_enps_analytics",
            "build_employee_churn_features",
        ):
            spark_task(mart.removeprefix("build_"), f"spark_jobs/gold/{mart}.py")

    dq_gold_gate = dq_gate("gold")

    refresh_reporting_layer = PythonOperator(
        task_id="refresh_reporting_layer",
        python_callable=_refresh_reporting_layer,
        op_kwargs={"ds": "{{ ds }}", "run_id": "{{ run_id }}"},
    )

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
