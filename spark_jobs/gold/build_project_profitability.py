"""Gold mart `gold_project_profitability` (+ per-project `gold_project_profitability_summary`).

Grain `(project_id, year_month)`, partitioned by `year_month`:
- Revenue side (`silver_invoices`, month of `issued_date`): `invoiced_revenue_eur` (positive
  amounts), `credit_notes_eur` (negative credit notes, kept as negatives),
  `net_revenue_eur = invoiced + credit notes`, invoice/credit-note counts and
  `open_receivables_eur` (unpaid, non-credit invoices).
- Labor side (`silver_timesheets`, month of `work_date`): every Silver timesheet carries a
  validated `project_id`, so all of its hours count as `billable_hours`. `labor_cost_eur =
  sum(hours * hourly_rate_eur)` where the rate is the employee's SCD2 version valid on
  `work_date` (point-in-time join, closed intervals) -- a mid-month raise prices the days
  before and after it at different rates.
- `gross_margin_eur = net_revenue_eur - labor_cost_eur`; `gross_margin_pct` is NULL when
  `net_revenue_eur = 0`; `budget_utilization_pct = labor_cost_eur / budget_eur * 100` for the
  month (the cumulative "budget burn" lives in the summary table).
- Project/client attributes (`client_id`, `client_name`, `client_tier`, `project_status`,
  `budget_eur`) are denormalized from the current `silver_projects` / `silver_clients`.

Incremental & idempotent: the months touched by this batch's timesheets/invoices (plus the
batch's own month) are recomputed from all Silver history and replaced via `replaceWhere`;
the summary is then rebuilt from the full monthly table. `--full-refresh` rebuilds all months.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_expected_schema,
    check_not_null_columns,
    check_ratio_threshold,
    check_reconciliation,
    check_unique_key,
    check_value_range,
)
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import (
    GoldContext,
    money,
    point_in_time,
    touched_values,
    write_partitions,
    year_month,
)
from spark_jobs.silver._common import overwrite_table

TABLE = "gold_project_profitability"
SUMMARY_TABLE = "gold_project_profitability_summary"

EXPECTED_SCHEMA = {
    "project_id": "string",
    "year_month": "string",
    "client_id": "string",
    "client_name": "string",
    "client_tier": "string",
    "project_status": "string",
    "budget_eur": "double",
    "invoiced_revenue_eur": "double",
    "credit_notes_eur": "double",
    "net_revenue_eur": "double",
    "invoice_count": "bigint",
    "credit_note_count": "bigint",
    "open_receivables_eur": "double",
    "billable_hours": "double",
    "contributor_count": "bigint",
    "labor_cost_eur": "double",
    "gross_margin_eur": "double",
    "gross_margin_pct": "double",
    "budget_utilization_pct": "double",
}
_AMOUNT_COLUMNS = (
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "open_receivables_eur",
    "billable_hours",
    "labor_cost_eur",
)
_COUNT_COLUMNS = ("invoice_count", "credit_note_count", "contributor_count")


def price_timesheets(timesheets: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Attach the point-in-time `hourly_rate_eur` and the row's `labor_cost_eur`."""
    return point_in_time(timesheets, employees_scd2, "work_date", ["hourly_rate_eur"]).withColumn(
        "labor_cost_eur", F.col("hours") * F.col("hourly_rate_eur")
    )


def labor_by_project_month(priced_timesheets: DataFrame) -> DataFrame:
    return (
        priced_timesheets.withColumn("year_month", year_month("work_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum("hours").alias("billable_hours"),
            F.sum("labor_cost_eur").alias("labor_cost_eur"),
            F.countDistinct("emp_id").alias("contributor_count"),
        )
    )


def revenue_by_project_month(invoices: DataFrame) -> DataFrame:
    is_credit = F.col("is_credit_note")
    return (
        invoices.withColumn("year_month", year_month("issued_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum(F.when(~is_credit, F.col("amount_eur")).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(is_credit, F.col("amount_eur")).otherwise(0.0)).alias("credit_notes_eur"),
            F.count(F.when(~is_credit, True)).alias("invoice_count"),
            F.count(F.when(is_credit, True)).alias("credit_note_count"),
            F.sum(F.when(~is_credit & ~F.col("is_paid"), F.col("amount_eur")).otherwise(0.0)).alias(
                "open_receivables_eur"
            ),
        )
    )


def project_attributes(projects: DataFrame, clients: DataFrame) -> DataFrame:
    """Current project + client descriptors (small dimension)."""
    return projects.select(
        "project_id",
        "client_id",
        F.col("status").alias("project_status"),
        "budget_eur",
    ).join(
        clients.select("client_id", "client_name", F.col("tier").alias("client_tier")),
        "client_id",
        "left",
    )


def _margin_columns(df: DataFrame) -> DataFrame:
    """Add net revenue, gross margin (EUR / %) and budget utilization; round to cents."""
    net = F.col("invoiced_revenue_eur") + F.col("credit_notes_eur")
    margin = net - F.col("labor_cost_eur")
    return (
        df.withColumn("net_revenue_eur", net)
        .withColumn("gross_margin_eur", margin)
        .withColumn(
            "gross_margin_pct",
            F.when(net != 0, F.round(margin / net * 100, 2)).otherwise(F.lit(None)),
        )
        .withColumn(
            "budget_utilization_pct",
            F.when(
                F.col("budget_eur") > 0,
                F.round(F.col("labor_cost_eur") / F.col("budget_eur") * 100, 2),
            ).otherwise(F.lit(None)),
        )
        .withColumn("net_revenue_eur", money("net_revenue_eur"))
        .withColumn("gross_margin_eur", money("gross_margin_eur"))
        .withColumn("invoiced_revenue_eur", money("invoiced_revenue_eur"))
        .withColumn("credit_notes_eur", money("credit_notes_eur"))
        .withColumn("open_receivables_eur", money("open_receivables_eur"))
        .withColumn("labor_cost_eur", money("labor_cost_eur"))
    )


def build_project_profitability(
    timesheets: DataFrame,
    invoices: DataFrame,
    employees_scd2: DataFrame,
    projects: DataFrame,
    clients: DataFrame,
) -> DataFrame:
    """Monthly project P&L from Silver facts (callers pre-filter facts to the target months)."""
    labor = labor_by_project_month(price_timesheets(timesheets, employees_scd2))
    revenue = revenue_by_project_month(invoices)
    combined = labor.join(revenue, ["project_id", "year_month"], "full_outer")
    for c in _AMOUNT_COLUMNS:
        combined = combined.withColumn(c, F.coalesce(F.col(c), F.lit(0.0)))
    for c in _COUNT_COLUMNS:
        combined = combined.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("bigint"))
    enriched = combined.join(
        F.broadcast(project_attributes(projects, clients)), "project_id", "left"
    )
    return _margin_columns(enriched).select(*EXPECTED_SCHEMA)


def build_project_summary(monthly: DataFrame, projects: DataFrame, clients: DataFrame) -> DataFrame:
    """One row per project (all projects, active or not) with lifetime totals & budget burn."""
    totals = monthly.groupBy("project_id").agg(
        *[F.sum(c).alias(c) for c in (*_AMOUNT_COLUMNS, "invoice_count", "credit_note_count")],
        F.min("year_month").alias("first_activity_month"),
        F.max("year_month").alias("last_activity_month"),
        F.countDistinct("year_month").alias("active_months"),
    )
    summary = project_attributes(projects, clients).join(totals, "project_id", "left")
    for c in _AMOUNT_COLUMNS:
        summary = summary.withColumn(c, F.coalesce(F.col(c), F.lit(0.0)))
    for c in ("invoice_count", "credit_note_count", "active_months"):
        summary = summary.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("bigint"))
    return (
        _margin_columns(summary)
        .withColumn("remaining_budget_eur", money(F.col("budget_eur") - F.col("labor_cost_eur")))
        .withColumn("is_over_budget", F.col("labor_cost_eur") > F.col("budget_eur"))
        .select(
            "project_id",
            "client_id",
            "client_name",
            "client_tier",
            "project_status",
            "budget_eur",
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "net_revenue_eur",
            "invoice_count",
            "credit_note_count",
            "open_receivables_eur",
            "billable_hours",
            "labor_cost_eur",
            "gross_margin_eur",
            "gross_margin_pct",
            "budget_utilization_pct",
            "remaining_budget_eur",
            "is_over_budget",
            "first_activity_month",
            "last_activity_month",
            "active_months",
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    full_refresh: bool = False,
) -> dict:
    ctx = GoldContext(spark, batch_date, lakehouse_root, run_id)
    timesheets_all = ctx.read("silver", "silver_timesheets")
    invoices_all = ctx.read("silver", "silver_invoices")
    scd2 = ctx.read("silver", "silver_employees_scd2")
    projects = ctx.read("silver", "silver_projects")
    clients = ctx.read("silver", "silver_clients")

    if full_refresh:
        months = touched_values(timesheets_all, year_month("work_date")) | touched_values(
            invoices_all, year_month("issued_date")
        )
    else:
        batch = F.col("_batch_date") == F.lit(ctx.batch_date)
        months = (
            {ctx.batch_date[:7]}
            | touched_values(timesheets_all.where(batch), year_month("work_date"))
            | touched_values(invoices_all.where(batch), year_month("issued_date"))
        )
    month_list = sorted(months)
    timesheets = timesheets_all.where(year_month("work_date").isin(month_list))
    invoices = invoices_all.where(year_month("issued_date").isin(month_list))

    monthly = build_project_profitability(timesheets, invoices, scd2, projects, clients)
    write_partitions(
        monthly.withColumn("_gold_updated_at", F.current_timestamp()),
        ctx.gold_path(TABLE),
        "year_month",
        month_list,
        full_refresh=full_refresh,
    )
    full_monthly = ctx.read("gold", TABLE)
    overwrite_table(
        build_project_summary(full_monthly, projects, clients).withColumn(
            "_gold_updated_at", F.current_timestamp()
        ),
        ctx.gold_path(SUMMARY_TABLE),
    )

    # ---- DQ: schema/keys, point-in-time coverage, Silver -> Gold reconciliation.
    written = full_monthly.where(F.col("year_month").isin(month_list))
    summary = ctx.read("gold", SUMMARY_TABLE)
    priced = price_timesheets(timesheets, scd2)
    silver = priced.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("hourly_rate_eur").isNull().cast("int")).alias("unpriced"),
        F.sum("hours").alias("hours"),
        F.sum("labor_cost_eur").alias("labor"),
    ).first()
    silver_net = invoices.agg(F.sum("amount_eur")).first()[0]
    gold = written.agg(
        F.count("*").alias("rows"),
        F.sum("billable_hours").alias("hours"),
        F.sum("labor_cost_eur").alias("labor"),
        F.sum("net_revenue_eur").alias("net"),
    ).first()
    cents_tolerance = 0.01 * max(gold["rows"], 1)  # per-row rounding to cents
    scope = ctx.dq_scope(TABLE)
    summary_scope = ctx.dq_scope(SUMMARY_TABLE)
    ctx.publish_checks(
        [
            check_expected_schema(written, EXPECTED_SCHEMA, **scope),
            check_not_null_columns(written, ["project_id", "year_month"], **scope),
            check_unique_key(written, ["project_id", "year_month"], **scope),
            check_not_null_columns(written, ["client_id", "budget_eur"], severity="WARN", **scope),
            check_ratio_threshold(
                silver["unpriced"] or 0,
                silver["rows"],
                check_name="unpriced_timesheet_rows",
                max_ratio=0.0,
                severity="ERROR",
                **scope,
            ),
            check_reconciliation(
                silver["hours"],
                gold["hours"],
                check_name="reconcile_billable_hours",
                abs_tolerance=0.01,
                **scope,
            ),
            check_reconciliation(
                silver["labor"],
                gold["labor"],
                check_name="reconcile_labor_cost_eur",
                abs_tolerance=cents_tolerance,
                **scope,
            ),
            check_reconciliation(
                silver_net,
                gold["net"],
                check_name="reconcile_net_revenue_eur",
                abs_tolerance=cents_tolerance,
                **scope,
            ),
            check_value_range(written, "billable_hours", min_value=0, **scope),
            check_value_range(written, "labor_cost_eur", min_value=0, **scope),
            check_value_range(written, "budget_utilization_pct", min_value=0, **scope),
            check_not_null_columns(summary, ["project_id"], **summary_scope),
            check_unique_key(summary, ["project_id"], **summary_scope),
            check_reconciliation(
                full_monthly.agg(F.sum("net_revenue_eur")).first()[0],
                summary.agg(F.sum("net_revenue_eur")).first()[0],
                check_name="reconcile_net_revenue_eur",
                abs_tolerance=0.01 * max(summary.count(), 1),
                **summary_scope,
            ),
        ]
    )
    return {"months": month_list, TABLE: gold["rows"], SUMMARY_TABLE: summary.count()}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--full-refresh", action="store_true", help="Recompute and overwrite all months."
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id, args.full_refresh))
    finally:
        spark.stop()
