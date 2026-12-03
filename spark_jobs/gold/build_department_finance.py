"""Gold mart `gold_department_finance`.

Grain `(department, category, year_month)`, partitioned by `year_month`:
- Expense metrics from `silver_expenses` (month of `expense_date`): `total_expense_eur`,
  `expense_count`, `avg_expense_eur`.
- Department-level workforce metrics, **repeated on every category row of the department and
  month** (prefixed `dept_`; never sum them across categories):
  * `dept_avg_headcount`: average daily active headcount over the observed days of the
    month (daily roster from `silver_employees_scd2`, clipped to the Silver watermark).
  * `dept_headcount_eom`: active headcount on the last observed day of the month.
  * `dept_capacity_hours`: `STANDARD_DAILY_HOURS` per active employee per weekday.
  * `dept_billable_hours`: Silver timesheet hours booked by employees while they belonged to
    the department (point-in-time department on `work_date`).
  * `dept_billable_utilization_pct = dept_billable_hours / dept_capacity_hours * 100`
    (weekend work counts as billable but adds no capacity, so >100% is possible).
- `dept_expense_eur_per_head = department total expenses in the month / dept_avg_headcount`.

Incremental & idempotent: months touched by the batch's expenses/timesheets plus the batch's
own month are recomputed from all Silver history and replaced (`replaceWhere`).
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    check_expected_schema,
    check_not_null_columns,
    check_reconciliation,
    check_unique_key,
    check_value_range,
)
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import (
    STANDARD_DAILY_HOURS,
    GoldContext,
    money,
    point_in_time,
    silver_watermark,
    touched_values,
    write_partitions,
    year_month,
)

TABLE = "gold_department_finance"

EXPECTED_SCHEMA = {
    "department": "string",
    "category": "string",
    "year_month": "string",
    "total_expense_eur": "double",
    "expense_count": "bigint",
    "avg_expense_eur": "double",
    "dept_avg_headcount": "double",
    "dept_headcount_eom": "bigint",
    "dept_capacity_hours": "double",
    "dept_billable_hours": "double",
    "dept_billable_utilization_pct": "double",
    "dept_expense_eur_per_head": "double",
}


def expenses_by_category_month(expenses: DataFrame) -> DataFrame:
    return (
        expenses.withColumn("year_month", year_month("expense_date"))
        .groupBy("department", "category", "year_month")
        .agg(
            F.sum("amount_eur").alias("total_expense_eur"),
            F.count("*").alias("expense_count"),
        )
        .withColumn("avg_expense_eur", money(F.col("total_expense_eur") / F.col("expense_count")))
        .withColumn("total_expense_eur", money("total_expense_eur"))
    )


def daily_roster(employees_scd2: DataFrame, months: list[str], watermark: date) -> DataFrame:
    """`(day, emp_id, department)` for every active employee-day of `months` up to watermark.

    Days start at the first SCD2 snapshot (no roster exists before the data starts).
    """
    spark = employees_scd2.sparkSession
    month_days = (
        spark.createDataFrame([(m,) for m in months], "year_month string")
        .withColumn("_first", F.to_date(F.concat(F.col("year_month"), F.lit("-01"))))
        .withColumn("day", F.explode(F.sequence("_first", F.last_day("_first"))))
        .where(F.col("day") <= F.lit(watermark))
        .select("year_month", "day")
    )
    data_start = employees_scd2.agg(F.min("valid_from").alias("_data_start"))
    calendar = month_days.crossJoin(data_start).where(F.col("day") >= F.col("_data_start"))
    active = employees_scd2.where(F.col("is_active")).select(
        "emp_id", "department", "valid_from", "valid_to"
    )
    return calendar.join(
        F.broadcast(active), F.col("day").between(F.col("valid_from"), F.col("valid_to"))
    ).select("year_month", "day", "emp_id", "department")


def department_workforce(
    roster: DataFrame, timesheets: DataFrame, employees_scd2: DataFrame
) -> DataFrame:
    """Department x month headcount, capacity and point-in-time billable hours."""
    observed_days = roster.groupBy("year_month").agg(
        F.countDistinct("day").alias("_observed_days"), F.max("day").alias("_last_day")
    )
    weekday = ~F.dayofweek("day").isin(1, 7)
    per_dept = roster.groupBy("department", "year_month").agg(
        F.count("*").alias("_employee_days"),
        F.sum(weekday.cast("int")).alias("_weekday_employee_days"),
    )
    eom = (
        roster.join(observed_days, "year_month")
        .where(F.col("day") == F.col("_last_day"))
        .groupBy("department", "year_month")
        .agg(F.count("*").alias("dept_headcount_eom"))
    )
    billable = (
        point_in_time(timesheets, employees_scd2, "work_date", ["department"], how="inner")
        .withColumn("year_month", year_month("work_date"))
        .groupBy("department", "year_month")
        .agg(F.sum("hours").alias("dept_billable_hours"))
    )
    capacity = F.col("_weekday_employee_days") * F.lit(STANDARD_DAILY_HOURS)
    return (
        per_dept.join(observed_days, "year_month")
        .join(eom, ["department", "year_month"], "left")
        .join(billable, ["department", "year_month"], "full_outer")
        .withColumn(
            "dept_avg_headcount",
            F.round(F.col("_employee_days") / F.col("_observed_days"), 2),
        )
        .withColumn("dept_headcount_eom", F.coalesce("dept_headcount_eom", F.lit(0)).cast("bigint"))
        .withColumn("dept_capacity_hours", F.coalesce(capacity, F.lit(0.0)).cast("double"))
        .withColumn("dept_billable_hours", F.coalesce("dept_billable_hours", F.lit(0.0)))
        .withColumn(
            "dept_billable_utilization_pct",
            F.when(
                F.col("dept_capacity_hours") > 0,
                F.round(F.col("dept_billable_hours") / F.col("dept_capacity_hours") * 100, 2),
            ),
        )
        .select(
            "department",
            "year_month",
            "dept_avg_headcount",
            "dept_headcount_eom",
            "dept_capacity_hours",
            "dept_billable_hours",
            "dept_billable_utilization_pct",
        )
    )


def build_department_finance(
    expenses: DataFrame,
    timesheets: DataFrame,
    employees_scd2: DataFrame,
    months: list[str],
    watermark: date,
) -> DataFrame:
    """Department finance for `months` (callers pre-filter facts to those months)."""
    by_category = expenses_by_category_month(expenses)
    workforce = department_workforce(
        daily_roster(employees_scd2, months, watermark), timesheets, employees_scd2
    )
    dept_total = Window.partitionBy("department", "year_month")
    return (
        by_category.join(workforce, ["department", "year_month"], "left")
        .withColumn(
            "dept_expense_eur_per_head",
            F.when(
                F.col("dept_avg_headcount") > 0,
                money(F.sum("total_expense_eur").over(dept_total) / F.col("dept_avg_headcount")),
            ),
        )
        .select(*EXPECTED_SCHEMA)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    full_refresh: bool = False,
) -> dict:
    ctx = GoldContext(spark, batch_date, lakehouse_root, run_id)
    expenses_all = ctx.read("silver", "silver_expenses")
    timesheets_all = ctx.read("silver", "silver_timesheets")
    scd2 = ctx.read("silver", "silver_employees_scd2")
    watermark = silver_watermark(timesheets_all, ctx.batch_date)

    if full_refresh:
        months = touched_values(expenses_all, year_month("expense_date")) | touched_values(
            timesheets_all, year_month("work_date")
        )
    else:
        batch = F.col("_batch_date") == F.lit(ctx.batch_date)
        months = (
            {ctx.batch_date[:7]}
            | touched_values(expenses_all.where(batch), year_month("expense_date"))
            | touched_values(timesheets_all.where(batch), year_month("work_date"))
        )
    month_list = sorted(months)
    expenses = expenses_all.where(year_month("expense_date").isin(month_list))
    timesheets = timesheets_all.where(year_month("work_date").isin(month_list))

    mart = build_department_finance(expenses, timesheets, scd2, month_list, watermark)
    write_partitions(
        mart.withColumn("_gold_updated_at", F.current_timestamp()),
        ctx.gold_path(TABLE),
        "year_month",
        month_list,
        full_refresh=full_refresh,
    )

    written = ctx.read("gold", TABLE).where(F.col("year_month").isin(month_list))
    silver = expenses.agg(F.count("*").alias("n"), F.sum("amount_eur").alias("eur")).first()
    gold = written.agg(
        F.count("*").alias("rows"),
        F.sum("expense_count").alias("n"),
        F.sum("total_expense_eur").alias("eur"),
    ).first()
    scope = ctx.dq_scope(TABLE)
    ctx.publish_checks(
        [
            check_expected_schema(written, EXPECTED_SCHEMA, **scope),
            check_not_null_columns(written, ["department", "category", "year_month"], **scope),
            check_unique_key(written, ["department", "category", "year_month"], **scope),
            check_reconciliation(
                silver["n"], gold["n"], check_name="reconcile_expense_count", **scope
            ),
            check_reconciliation(
                silver["eur"],
                gold["eur"],
                check_name="reconcile_total_expense_eur",
                abs_tolerance=0.01 * max(gold["rows"], 1),
                **scope,
            ),
            check_value_range(written, "total_expense_eur", min_value=0, **scope),
            check_not_null_columns(written, ["dept_avg_headcount"], severity="WARN", **scope),
            # Soft sanity bound: >150% utilization usually means a capacity/roster problem.
            check_value_range(
                written,
                "dept_billable_utilization_pct",
                min_value=0,
                max_value=150,
                severity="WARN",
                **scope,
            ),
        ]
    )
    return {"months": month_list, "watermark": watermark.isoformat(), TABLE: gold["rows"]}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--full-refresh", action="store_true", help="Recompute and overwrite all months."
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id, args.full_refresh))
    finally:
        spark.stop()
