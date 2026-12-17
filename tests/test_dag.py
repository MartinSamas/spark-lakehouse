"""Structure tests for `dags/medallion_daily_dag.py` (run in the Airflow container).

docker compose exec airflow-scheduler pytest -q -p no:cacheprovider /opt/workspace/tests/test_dag.py
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

airflow_settings = pytest.importorskip("airflow.settings", reason="needs Airflow")
DAG_FILE = Path(airflow_settings.DAGS_FOLDER) / "medallion_daily_dag.py"
FRIDAY, SATURDAY = "2026-01-09", "2026-01-10"


@pytest.fixture(scope="module")
def dag_module():
    spec = importlib.util.spec_from_file_location("medallion_daily_dag", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_dag_imports_without_placeholders(dag_module) -> None:
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAG_FILE), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.get_dag("medallion_daily_pipeline")
    assert dag.max_active_runs == 1
    assert not [t.task_id for t in dag.tasks if t.task_type == "EmptyOperator"]
    assert len(dag.task_group_dict["silver_transform"].children) == 8
    assert len(dag.task_group_dict["gold_marts"].children) == 5


def test_layers_are_gated_in_order(dag_module) -> None:
    dag = dag_module.dag
    order = [
        "dq_bronze_gate",
        "silver_transform.transform_clients",
        "dq_silver_gate",
        "gold_marts.project_profitability",
        "dq_gold_gate",
        "refresh_reporting_layer",
    ]
    for upstream, downstream in zip(order, order[1:]):
        assert upstream in dag.get_task(downstream).get_flat_relative_ids(upstream=True)
    for gate in ("dq_bronze_gate", "dq_silver_gate", "dq_gold_gate"):
        assert dag.get_task(gate).retries == 0  # deterministic: never retried
    assert dag.get_task("gold_marts.project_profitability").retries == 2


def test_spark_tasks_are_parameterized_by_logical_date(dag_module) -> None:
    for task in dag_module.dag.tasks:
        if task.task_type == "BashOperator":
            assert '--batch-date "{{ ds }}"' in task.bash_command, task.task_id


def test_landing_sensor_skips_fx_on_weekends(dag_module, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(dag_module, "LANDING_ROOT", str(tmp_path))
    for ds in (FRIDAY, SATURDAY):
        for table in dag_module.DAILY_MANDATORY:
            (tmp_path / table / f"date={ds}").mkdir(parents=True)
    for path in dag_module.FULL_LOADS:
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).touch()
    assert dag_module.missing_landing_files(SATURDAY) == []
    assert dag_module.missing_landing_files(FRIDAY) == [f"fx_rates/date={FRIDAY}"]
