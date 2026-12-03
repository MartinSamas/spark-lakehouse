"""Gold mart `gold_department_finance`.

Grain: `(department, category, year_month)`.

- `total_expense_eur`, `expense_count`: `silver_expenses` by `expense_date` month.
- Department-month workforce metrics (repeated on every category row of that
  department-month, since they have no category dimension):
  * `avg_headcount`: average daily count of active employees in the department
    (point-in-time department from `silver_employees_scd2`, `is_active = true`).
  * `capacity_hours`: active employee **weekdays** x 8h.
  * `billable_hours`: `silver_timesheets` hours, attributed to the employee's department
    on `work_date` (point-in-time).
  * `billable_utilization_pct = billable_hours / capacity_hours * 100` (weekend hours
    count as billable, so values above 100% are possible and meaningful).
- The workforce calendar runs from the first SCD2 date to the latest loaded batch date.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_column_range, check_not_null_columns, check_unique_key
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import (
    WORKDAY_HOURS,
    LakehouseContext,
    data_end_date,
    dq_common,
    money,
    pct,
    pit_employee_join,
    publish_gold,
    year_month,
)

KEY = ["department", "category", "year_month"]


def expenses_by_month(expenses: DataFrame) -> DataFrame:
    return (
        expenses.withColumn("year_month", year_month("expense_date"))
        .groupBy(*KEY)
        .agg(
            F.sum("amount_eur").alias("total_expense_eur"),
            F.count("*").alias("expense_count"),
        )
    )


def workforce_by_month(employees_scd2: DataFrame, end_date: str) -> DataFrame:
    """Average headcount and weekday capacity per `(department, year_month)`."""
    start = employees_scd2.agg(F.min("valid_from")).first()[0]
    end = F.to_date(F.lit(end_date))
    active_days = (
        employees_scd2.filter("is_active")
        .withColumn("_from", F.greatest("valid_from", F.lit(start)))
        .withColumn("_to", F.least("valid_to", end))
        .filter(F.col("_from") <= F.col("_to"))
        .select(
            "emp_id",
            "department",
            F.explode(F.sequence("_from", "_to")).alias("day"),
        )
        .withColumn("year_month", year_month("day"))
        .withColumn("is_weekday", ~F.dayofweek("day").isin(1, 7))
    )
    days_in_month = (
        active_days.select("year_month", "day").distinct().groupBy("year_month").count()
    ).withColumnRenamed("count", "_days_observed")
    return (
        active_days.groupBy("department", "year_month")
        .agg(
            F.count("*").alias("_employee_days"),
            F.sum(F.col("is_weekday").cast("int")).alias("_employee_weekdays"),
        )
        .join(days_in_month, "year_month")
        .withColumn("avg_headcount", F.round(F.col("_employee_days") / F.col("_days_observed"), 1))
        .withColumn("capacity_hours", F.col("_employee_weekdays") * F.lit(WORKDAY_HOURS))
        .drop("_employee_days", "_employee_weekdays", "_days_observed")
    )


def billable_by_month(timesheets: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    return (
        pit_employee_join(timesheets, "work_date", employees_scd2, ["department"])
        .withColumn("year_month", year_month("work_date"))
        .groupBy("department", "year_month")
        .agg(F.sum("hours").alias("billable_hours"))
    )


def build_department_finance(
    expenses: DataFrame, timesheets: DataFrame, employees_scd2: DataFrame, end_date: str
) -> DataFrame:
    workforce = workforce_by_month(employees_scd2, end_date).join(
        billable_by_month(timesheets, employees_scd2), ["department", "year_month"], "left"
    )
    return (
        expenses_by_month(expenses)
        .join(workforce, ["department", "year_month"], "left")
        .fillna(0.0, subset=["billable_hours"])
        .withColumn(
            "billable_utilization_pct", pct(F.col("billable_hours"), F.col("capacity_hours"))
        )
        .withColumn("total_expense_eur", money(F.col("total_expense_eur")))
        .withColumn(
            "expense_per_head_eur",
            money(F.col("total_expense_eur") / F.col("avg_headcount")),
        )
        .withColumn("billable_hours", F.round("billable_hours", 2))
        .select(
            *KEY,
            "total_expense_eur",
            "expense_count",
            "expense_per_head_eur",
            "avg_headcount",
            "capacity_hours",
            "billable_hours",
            "billable_utilization_pct",
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    ctx = LakehouseContext(spark, batch_date, lakehouse_root, run_id)
    end = data_end_date(ctx) or ctx.batch_date
    mart = build_department_finance(
        ctx.read("silver", "silver_expenses"),
        ctx.read("silver", "silver_timesheets"),
        ctx.read("silver", "silver_employees_scd2"),
        str(end),
    )
    written = publish_gold(ctx, "gold_department_finance", mart)
    common = dq_common(ctx, "gold_department_finance")
    ctx.publish_checks(
        [
            check_not_null_columns(written, KEY, **common),
            check_unique_key(written, KEY, **common),
            check_column_range(written, "total_expense_eur", min_value=0, **common),
            check_column_range(written, "billable_utilization_pct", min_value=0, **common),
            # Spend in a department-month without any active employee is suspicious, not fatal.
            check_not_null_columns(written, ["avg_headcount"], **{**common, "severity": "WARN"}),
        ]
    )
    return {"gold_department_finance": written.count()}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
