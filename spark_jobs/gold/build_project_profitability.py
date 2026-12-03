"""Gold mart `gold_project_profitability` (+ `gold_project_summary`).

Grain: `(project_id, year_month)`; `gold_project_summary` has one row per project.

- Revenue from `silver_invoices` (orphans already quarantined), bucketed by `issued_date`:
  `invoiced_revenue_eur` (positive amounts), `credit_notes_eur` (negative amounts, kept
  negative), `net_revenue_eur = invoiced + credit_notes`.
- Labor from `silver_timesheets`, bucketed by `work_date`: `billable_hours` and
  `labor_cost_eur = sum(hours * hourly_rate_eur)` using the employee's **point-in-time** rate:
  `ts.work_date BETWEEN emp.valid_from AND emp.valid_to` on `silver_employees_scd2`.
- Revenue and labor months are combined with a full outer join (a month can have only one).
- `gross_margin_eur = net_revenue_eur - labor_cost_eur`,
  `gross_margin_pct = gross_margin_eur / net_revenue_eur * 100` (NULL when revenue is 0).
- `budget_utilization_pct` is **cumulative** budget burn:
  `cumulative_labor_cost_eur` (all months up to and including this one) / `budget_eur` * 100.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    build_result,
    check_column_range,
    check_not_null_columns,
    check_unique_key,
)
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import (
    LakehouseContext,
    dq_common,
    money,
    pct,
    pit_employee_join,
    publish_gold,
    year_month,
)

MONTHLY_COLUMNS = (
    "project_id",
    "year_month",
    "client_id",
    "project_status",
    "budget_eur",
    "invoice_count",
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "net_revenue_eur",
    "billable_hours",
    "labor_cost_eur",
    "gross_margin_eur",
    "gross_margin_pct",
    "cumulative_labor_cost_eur",
    "budget_utilization_pct",
)


def revenue_by_month(invoices: DataFrame) -> DataFrame:
    return (
        invoices.withColumn("year_month", year_month("issued_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.count("*").alias("invoice_count"),
            F.sum(F.when(~F.col("is_credit_note"), F.col("amount_eur")).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(F.col("is_credit_note"), F.col("amount_eur")).otherwise(0.0)).alias(
                "credit_notes_eur"
            ),
        )
    )


def costed_timesheets(timesheets: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Timesheets with the point-in-time `hourly_rate_eur` (left join keeps unmatched rows)."""
    return pit_employee_join(
        timesheets, "work_date", employees_scd2, ["hourly_rate_eur"], how="left"
    ).withColumn("labor_cost_eur", F.col("hours") * F.col("hourly_rate_eur"))


def labor_by_month(costed: DataFrame) -> DataFrame:
    return (
        costed.withColumn("year_month", year_month("work_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum("hours").alias("billable_hours"),
            F.sum("labor_cost_eur").alias("labor_cost_eur"),
        )
    )


def build_monthly(revenue: DataFrame, labor: DataFrame, projects: DataFrame) -> DataFrame:
    proj = projects.select(
        "project_id", "client_id", F.col("status").alias("project_status"), "budget_eur"
    )
    cumulative = (
        Window.partitionBy("project_id")
        .orderBy("year_month")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    monthly = revenue.join(labor, ["project_id", "year_month"], "full_outer").fillna(
        0.0,
        subset=[
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "billable_hours",
            "labor_cost_eur",
        ],
    )
    return (
        monthly.fillna(0, subset=["invoice_count"])
        .join(proj, "project_id", "left")
        .withColumn("net_revenue_eur", F.col("invoiced_revenue_eur") + F.col("credit_notes_eur"))
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn("gross_margin_pct", pct(F.col("gross_margin_eur"), F.col("net_revenue_eur")))
        .withColumn("cumulative_labor_cost_eur", F.sum("labor_cost_eur").over(cumulative))
        .withColumn(
            "budget_utilization_pct",
            pct(F.col("cumulative_labor_cost_eur"), F.col("budget_eur")),
        )
        .select(*MONTHLY_COLUMNS)
        .withColumn("billable_hours", F.round("billable_hours", 2))
        .transform(_round_money)
    )


def build_summary(monthly: DataFrame) -> DataFrame:
    """One row per project: lifetime totals, margin and budget burn."""
    return (
        monthly.groupBy("project_id", "client_id", "project_status", "budget_eur")
        .agg(
            F.min("year_month").alias("first_month"),
            F.max("year_month").alias("last_month"),
            F.sum("invoice_count").alias("invoice_count"),
            F.sum("invoiced_revenue_eur").alias("invoiced_revenue_eur"),
            F.sum("credit_notes_eur").alias("credit_notes_eur"),
            F.sum("net_revenue_eur").alias("net_revenue_eur"),
            F.sum("billable_hours").alias("billable_hours"),
            F.sum("labor_cost_eur").alias("labor_cost_eur"),
        )
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn("gross_margin_pct", pct(F.col("gross_margin_eur"), F.col("net_revenue_eur")))
        .withColumn("budget_utilization_pct", pct(F.col("labor_cost_eur"), F.col("budget_eur")))
        .withColumn("billable_hours", F.round("billable_hours", 2))
        .transform(_round_money)
    )


def _round_money(df: DataFrame) -> DataFrame:
    for c in df.columns:
        if c.endswith("_eur"):
            df = df.withColumn(c, money(F.col(c)))
    return df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    ctx = LakehouseContext(spark, batch_date, lakehouse_root, run_id)
    costed = costed_timesheets(
        ctx.read("silver", "silver_timesheets"), ctx.read("silver", "silver_employees_scd2")
    )
    monthly = build_monthly(
        revenue_by_month(ctx.read("silver", "silver_invoices")),
        labor_by_month(costed),
        ctx.read("silver", "silver_projects"),
    )
    written = publish_gold(ctx, "gold_project_profitability", monthly)
    summary = publish_gold(ctx, "gold_project_summary", build_summary(written))

    uncosted = costed.filter(F.col("hourly_rate_eur").isNull()).count()
    monthly_dq = dq_common(ctx, "gold_project_profitability")
    summary_dq = dq_common(ctx, "gold_project_summary")
    ctx.publish_checks(
        [
            check_not_null_columns(written, ["project_id", "year_month"], **monthly_dq),
            check_unique_key(written, ["project_id", "year_month"], **monthly_dq),
            # Every billable hour must be costed with a point-in-time rate.
            build_result(
                check_name="labor_cost_point_in_time_complete",
                failed_count=uncosted,
                total_count=costed.count(),
                **monthly_dq,
            ),
            check_column_range(written, "billable_hours", min_value=0, **monthly_dq),
            check_column_range(written, "labor_cost_eur", min_value=0, **monthly_dq),
            check_unique_key(summary, ["project_id"], **summary_dq),
        ]
    )
    return {"gold_project_profitability": written.count(), "gold_project_summary": summary.count()}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
