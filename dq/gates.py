"""Central DQ gates run by the orchestrator between Medallion layers.

    spark-submit dq/gates.py --layer {bronze,silver,gold} --batch-date YYYY-MM-DD --run-id R

Each gate writes its results to `dq_audit_results` and raises `DQGateFailedError` (failing the
Airflow task) when any ERROR check fails.

- **bronze** (`layer=bronze`): mandatory daily partitions are non-empty (`fx_rates` may be
  empty on weekends), technical metadata columns are populated, corrupt JSON records are
  counted (WARN), and full-load reference tables are present (`survey_questions` = 10 rows).
- **silver** (`layer=silver_gate`): every Silver job wrote passing audit records for this
  batch; fact primary keys are unique across **all** partitions (backfill/idempotency guard);
  and every Bronze row of the batch is accounted for (`bronze = silver + quarantine`).
- **gold** (`layer=gold_gate`): every existing Gold table was rebuilt and audited for this
  batch without failures and is non-empty; Gold revenue and expense totals reconcile with
  Silver.

Gate results use their own `layer` value so the audit writer (which replaces records per
`(batch_date, layer, table_name)`) never deletes the per-job records they inspect.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    build_result,
    check_non_empty_partition,
    check_not_null_columns,
    check_ratio_threshold,
    check_unique_key,
)
from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

BRONZE_DAILY_MANDATORY = ("employees", "timesheets", "invoices", "expenses", "crm_events")
BRONZE_WEEKDAY_ONLY = ("fx_rates",)
BRONZE_JSON_TABLES = ("fx_rates", "invoices", "crm_events", "employee_surveys")
BRONZE_FULL_LOADS = {"clients": None, "projects": None, "survey_questions": 10}
METADATA_COLUMNS = ["_batch_date", "_ingested_at", "_source_file"]

SILVER_JOB_TABLES = (
    "silver_clients",
    "silver_projects",
    "silver_fx_rates_daily",
    "silver_employees_scd2",
    "silver_timesheets",
    "silver_invoices",
    "silver_expenses",
    "silver_crm_events",
)
SILVER_SURVEY_TABLES = ("silver_survey_responses", "silver_survey_answers")
# silver table -> (primary key, bronze table, quarantine table)
SILVER_FACTS = {
    "silver_timesheets": (["ts_id"], "timesheets", "timesheets"),
    "silver_invoices": (["inv_id"], "invoices", "invoices"),
    "silver_expenses": (["exp_id"], "expenses", "expenses"),
    "silver_crm_events": (["event_id"], "crm_events", "crm_events"),
    "silver_survey_responses": (["survey_id"], "employee_surveys", "survey_responses"),
    "silver_survey_answers": (["survey_id", "question_id"], None, None),
}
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


class Gate:
    def __init__(self, spark: SparkSession, batch_date: str, run_id: str | None, root: str | None):
        self.spark = spark
        self.batch_date = date.fromisoformat(batch_date).isoformat()
        self.run_id = run_id or f"manual-{self.batch_date}-{uuid.uuid4().hex[:8]}"
        self.root = get_lakehouse_root(root)

    def path(self, zone: str, table: str) -> str:
        return join_path(self.root, zone, table)

    def exists(self, zone: str, table: str) -> bool:
        from delta.tables import DeltaTable

        return DeltaTable.isDeltaTable(self.spark, self.path(zone, table))

    def read(self, zone: str, table: str) -> DataFrame:
        return self.spark.read.format("delta").load(self.path(zone, table))

    def partition(self, zone: str, table: str) -> DataFrame | None:
        if not self.exists(zone, table):
            return None
        return self.read(zone, table).filter(F.col("_batch_date") == F.lit(self.batch_date))

    def common(self, layer: str, table: str) -> dict:
        return dict(run_id=self.run_id, batch_date=self.batch_date, layer=layer, table_name=table)

    def audit_rows(self, layer: str) -> DataFrame | None:
        if not self.exists("dq", "dq_audit_results"):
            return None
        return self.read("dq", "dq_audit_results").filter(
            (F.col("batch_date") == F.lit(self.batch_date)) & (F.col("layer") == layer)
        )

    def audit_present_and_passing(self, gate_layer: str, layer: str, tables) -> list:
        """One check per table: audit rows exist for this batch and none has FAIL."""
        audit = self.audit_rows(layer)
        stats = {}
        if audit is not None:
            stats = {
                r.table_name: (r.n, r.failed)
                for r in audit.groupBy("table_name")
                .agg(
                    F.count("*").alias("n"),
                    F.sum((F.col("status") == "FAIL").cast("int")).alias("failed"),
                )
                .collect()
            }
        results = []
        for table in tables:
            n, failed = stats.get(table, (0, 0))
            results.append(
                build_result(
                    check_name="job_audit_present_and_passing",
                    failed_count=failed if n else 1,
                    total_count=n,
                    **self.common(gate_layer, table),
                )
            )
        return results


def bronze_gate(g: Gate) -> list[DQCheckResult]:
    results: list[DQCheckResult] = []
    empty = g.spark.createDataFrame([], "_batch_date date")
    # `employee_surveys` only drops during pulse waves, so it has no non-empty requirement.
    for table in (*BRONZE_DAILY_MANDATORY, *BRONZE_WEEKDAY_ONLY):
        part = g.partition("bronze", table)
        common = g.common("bronze", table)
        results.append(
            check_non_empty_partition(
                part if part is not None else empty,
                allow_weekends_empty=table in BRONZE_WEEKDAY_ONLY,
                **common,
            )
        )
        if part is not None:
            results.append(check_not_null_columns(part, METADATA_COLUMNS, **common))
    for table in BRONZE_JSON_TABLES:
        part = g.partition("bronze", table)
        if part is None:
            continue
        total = part.count()
        if total == 0:
            continue
        corrupt = part.filter(F.col("_corrupt_record").isNotNull()).count()
        results.append(
            check_ratio_threshold(
                corrupt,
                total,
                check_name="corrupt_json_records",
                max_ratio=0.0,
                severity="WARN",
                **g.common("bronze", table),
            )
        )
    for table, expected in BRONZE_FULL_LOADS.items():
        count = g.read("bronze", table).count() if g.exists("bronze", table) else 0
        violated = count == 0 if expected is None else count != expected
        results.append(
            build_result(
                check_name="full_load_present" if expected is None else f"row_count_eq_{expected}",
                failed_count=1 if violated else 0,
                total_count=count,
                violated=violated,
                **g.common("bronze", table),
            )
        )
    return results


def silver_gate(g: Gate) -> list[DQCheckResult]:
    surveys_loaded = g.exists("bronze", "employee_surveys")
    expected = (*SILVER_JOB_TABLES, *(SILVER_SURVEY_TABLES if surveys_loaded else ()))
    results = g.audit_present_and_passing("silver_gate", "silver", expected)

    for table, (key, bronze_table, quarantine_table) in SILVER_FACTS.items():
        if not g.exists("silver", table):
            continue
        common = g.common("silver_gate", table)
        # Across all partitions: a re-run or overlapping backfill must never duplicate keys.
        unique = check_unique_key(g.read("silver", table), key, **common)
        results.append(
            build_result(
                check_name="unique_across_all_batches_" + "_".join(key),
                failed_count=unique.failed_count,
                total_count=unique.total_count,
                **common,
            )
        )
        if bronze_table and g.exists("bronze", bronze_table):
            bronze_n = g.partition("bronze", bronze_table).count()
            silver_n = g.partition("silver", table).count()
            q = g.partition("silver_quarantine", quarantine_table)
            q_n = q.count() if q is not None else 0
            results.append(
                build_result(
                    check_name="bronze_reconciles_silver_plus_quarantine",
                    failed_count=abs(bronze_n - silver_n - q_n),
                    total_count=bronze_n,
                    **common,
                )
            )
    return results


def gold_gate(g: Gate) -> list[DQCheckResult]:
    existing = [t for t in GOLD_TABLES if g.exists("gold", t)]
    results = g.audit_present_and_passing("gold_gate", "gold", existing)
    for table in existing:
        n = g.read("gold", table).count()
        results.append(
            build_result(
                check_name="non_empty",
                failed_count=0 if n else 1,
                total_count=n,
                violated=n == 0,
                **g.common("gold_gate", table),
            )
        )

    def reconcile(gold_table: str, gold_col: str, silver_table: str, silver_col: str) -> None:
        if not (g.exists("gold", gold_table) and g.exists("silver", silver_table)):
            return
        gold_df = g.read("gold", gold_table)
        gold_sum = gold_df.agg(F.sum(gold_col)).first()[0] or 0.0
        silver_sum = g.read("silver", silver_table).agg(F.sum(silver_col)).first()[0] or 0.0
        # Gold rows are rounded to cents: allow half a cent per Gold row.
        tolerance = 0.005 * gold_df.count() + 0.01
        diff = abs(gold_sum - silver_sum)
        results.append(
            build_result(
                check_name=f"{gold_col}_reconciles_with_{silver_table}",
                failed_count=0 if diff <= tolerance else 1,
                total_count=1,
                violated=diff > tolerance,
                **g.common("gold_gate", gold_table),
            )
        )

    reconcile("gold_project_profitability", "net_revenue_eur", "silver_invoices", "amount_eur")
    reconcile("gold_department_finance", "total_expense_eur", "silver_expenses", "amount_eur")
    return results


GATES = {"bronze": bronze_gate, "silver": silver_gate, "gold": gold_gate}


def run_gate(
    spark: SparkSession,
    layer: str,
    batch_date: str,
    run_id: str | None = None,
    lakehouse_root: str | None = None,
) -> list[DQCheckResult]:
    g = Gate(spark, batch_date, run_id, lakehouse_root)
    results = GATES[layer](g)
    write_audit_results(spark, results, g.path("dq", "dq_audit_results"))
    enforce_dq_gate(results)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a Medallion DQ gate.")
    parser.add_argument("--layer", required=True, choices=list(GATES))
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args()
    spark = get_spark_session(f"dq-{args.layer}-gate")
    try:
        results = run_gate(spark, args.layer, args.batch_date, args.run_id, args.lakehouse_root)
        bad = [r for r in results if r.status != "PASS"]
        print(f"DQ {args.layer} gate passed: {len(results)} checks, {len(bad)} warnings")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
