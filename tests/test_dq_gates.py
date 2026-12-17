"""Tests for the orchestrator DQ gates (`dq/gates.py`): each gate must block bad batches."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from dq.checks import build_result
from dq.framework import DQGateFailedError, write_audit_results
from dq.gates import BRONZE_JSON_TABLES, SILVER_JOB_TABLES, run_gate
from spark_jobs.common.spark_session import join_path

FRIDAY, SATURDAY = "2026-01-09", "2026-01-10"
TS = datetime(2026, 1, 9, 6, 0, 0)


def _write(df, root: Path, zone: str, table: str, mode: str = "overwrite") -> None:
    df.write.format("delta").mode(mode).save(join_path(str(root), zone, table))


def _bronze_rows(spark, batch_date: str, n: int, table: str):
    corrupt = ", _corrupt_record string" if table in BRONZE_JSON_TABLES else ""
    rows = [
        (f"{table}-{i}", date.fromisoformat(batch_date), TS, f"{table}/date={batch_date}/f")
        + ((None,) if corrupt else ())
        for i in range(n)
    ]
    schema = f"id string, _batch_date date, _ingested_at timestamp, _source_file string{corrupt}"
    return spark.createDataFrame(rows, schema)


def _bronze_lakehouse(spark, root: Path, batch_date: str, *, skip=(), empty=()) -> None:
    for table in ("employees", "timesheets", "invoices", "expenses", "crm_events", "fx_rates"):
        if table in skip:
            continue
        _write(
            _bronze_rows(spark, batch_date, 0 if table in empty else 3, table),
            root,
            "bronze",
            table,
        )
    for table, n in (("clients", 5), ("projects", 5), ("survey_questions", 10)):
        _write(_bronze_rows(spark, batch_date, n, table), root, "bronze", table)


def test_bronze_gate_passes_complete_weekday_batch(spark, tmp_path: Path) -> None:
    _bronze_lakehouse(spark, tmp_path, FRIDAY)
    results = run_gate(spark, "bronze", FRIDAY, "t", str(tmp_path))
    assert all(r.status == "PASS" for r in results)


def test_bronze_gate_allows_empty_fx_on_weekends_only(spark, tmp_path: Path) -> None:
    _bronze_lakehouse(spark, tmp_path / "sat", SATURDAY, empty=("fx_rates",))
    run_gate(spark, "bronze", SATURDAY, "t", str(tmp_path / "sat"))  # does not raise

    _bronze_lakehouse(spark, tmp_path / "fri", FRIDAY, empty=("fx_rates",))
    with pytest.raises(DQGateFailedError, match="fx_rates"):
        run_gate(spark, "bronze", FRIDAY, "t", str(tmp_path / "fri"))


@pytest.mark.parametrize("problem", ["empty_partition", "missing_table"])
def test_bronze_gate_blocks_missing_mandatory_partition(spark, tmp_path: Path, problem) -> None:
    kwargs = (
        {"empty": ("timesheets",)} if problem == "empty_partition" else {"skip": ("timesheets",)}
    )
    _bronze_lakehouse(spark, tmp_path, FRIDAY, **kwargs)
    with pytest.raises(DQGateFailedError, match="timesheets"):
        run_gate(spark, "bronze", FRIDAY, "t", str(tmp_path))
    audit = spark.read.format("delta").load(join_path(str(tmp_path), "dq", "dq_audit_results"))
    assert audit.filter("table_name = 'timesheets' AND status = 'FAIL'").count() == 1


def _silver_lakehouse(spark, root: Path, *, duplicate_across_batches=False, lost_rows=0) -> None:
    """One timesheets batch on Jan 9 (5 bronze = 4 silver + 1 quarantine), plus audit records."""
    d1, d0 = date(2026, 1, 9), date(2026, 1, 8)
    bronze = [(f"TS_{i}", d1) for i in range(5)]
    silver = [(f"TS_{i}", d1) for i in range(4 - lost_rows)]
    if duplicate_across_batches:
        silver.append(("TS_0", d0))  # same key already published by an earlier batch
    schema = "ts_id string, _batch_date date"
    _write(spark.createDataFrame(bronze, schema), root, "bronze", "timesheets")
    _write(spark.createDataFrame(silver, schema), root, "silver", "silver_timesheets")
    _write(spark.createDataFrame([("TS_4", d1)], schema), root, "silver_quarantine", "timesheets")
    audit = [
        build_result(
            check_name="ok", failed_count=0, total_count=1, run_id="t",
            batch_date=FRIDAY, layer="silver", table_name=table,
        )
        for table in SILVER_JOB_TABLES
    ]  # fmt: skip
    write_audit_results(spark, audit, join_path(str(root), "dq", "dq_audit_results"))


def test_silver_gate_passes_reconciled_batch(spark, tmp_path: Path) -> None:
    _silver_lakehouse(spark, tmp_path)
    results = run_gate(spark, "silver", FRIDAY, "t", str(tmp_path))
    assert {r.check_name for r in results} >= {
        "job_audit_present_and_passing",
        "unique_across_all_batches_ts_id",
        "bronze_reconciles_silver_plus_quarantine",
    }


@pytest.mark.parametrize(
    ("kwargs", "check"),
    [
        ({"duplicate_across_batches": True}, "unique_across_all_batches_ts_id"),
        ({"lost_rows": 1}, "bronze_reconciles_silver_plus_quarantine"),
    ],
)
def test_silver_gate_blocks_duplicates_and_lost_rows(spark, tmp_path: Path, kwargs, check) -> None:
    _silver_lakehouse(spark, tmp_path, **kwargs)
    with pytest.raises(DQGateFailedError, match=check):
        run_gate(spark, "silver", FRIDAY, "t", str(tmp_path))


def test_silver_gate_blocks_when_a_job_did_not_publish_audit(spark, tmp_path: Path) -> None:
    _silver_lakehouse(spark, tmp_path)
    audit_path = join_path(str(tmp_path), "dq", "dq_audit_results")
    audit = spark.read.format("delta").load(audit_path).filter("table_name != 'silver_expenses'")
    audit.write.format("delta").mode("overwrite").save(audit_path)
    with pytest.raises(DQGateFailedError, match="silver_expenses"):
        run_gate(spark, "silver", FRIDAY, "t", str(tmp_path))
