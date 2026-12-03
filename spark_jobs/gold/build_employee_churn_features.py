"""Gold point-in-time ML feature table `gold_employee_churn_features`.

Grain `(emp_id, survey_wave)`: one leak-free snapshot per **closed** survey wave. The
snapshot day is the day after the wave's last drop -- Wave 1 (drops 2026-01-09..16) gives the
required **day-17 cut (2026-01-17)**; `WHERE survey_wave = 1` is the spec's `emp_id`-grain
table. Later waves (Wave 2 = 2026-02-28 snapshot, and waves dropping in the 70-day holdout)
add out-of-time snapshots with the same feature definitions.

Population: employees active on the snapshot day (SCD2 version valid that day).

Features -- every input is restricted to what was known on the snapshot day:
- SCD2 attributes of the version valid on the snapshot day: `department`, `seniority_level`,
  `role`, `work_mode`, `manager_id`, `distance_km`, `hourly_rate_eur`.
- `compa_ratio = hourly_rate_eur / median(hourly_rate_eur)` of the active peers in the same
  `(department, seniority_level)` on the snapshot day.
- `tenure_years` (since `hire_date`), `months_since_promotion` (since `last_promotion_date`,
  or `hire_date` if never promoted), `direct_report_count`.
- Early timesheet behaviour over the `TIMESHEET_LOOKBACK_DAYS` days ending on the snapshot
  (days 1-17 for Wave 1), using only rows whose `_batch_date` is on/before the snapshot (no
  late-arriving rows): `total_hours`, `days_worked`, `avg_daily_hours`, `weekend_work_days`,
  `weekend_hours`, `distinct_projects`.
- The wave's survey answers: `has_survey_response`, raw `enps_score` (Q01, 0-10),
  `enps_category` and the Q02-Q10 driver scores (NULL for non-respondents).

Target (the only forward-looking columns, prefixed `label_` / named `churned_*`):
- `churned_within_quarter = 1` when the first `termination_date` falls in
  `(snapshot_date, snapshot_date + 90d]`; `0` when that whole window has been observed
  without a departure; NULL while the window is still open (`label_is_final = false`).
- `label_churn_type` (voluntary / involuntary) for analysis only -- never a feature.

Fully rebuilt each run (labels mature as the Silver watermark advances).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_expected_schema,
    check_not_null_columns,
    check_ratio_threshold,
    check_unique_key,
    check_value_range,
)
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import (
    DRIVER_COLUMNS,
    EMPTY_ANSWERS_DDL,
    EMPTY_RESPONSES_DDL,
    GoldContext,
    driver_scores_wide,
    first_termination,
    latest_response_per_wave,
    population_at_snapshots,
    silver_watermark,
    survey_wave_calendar,
)
from spark_jobs.silver._common import overwrite_table

TABLE = "gold_employee_churn_features"
# Snapshot day + 16 previous days: exactly days 1-17 for the Wave 1 (day-17) snapshot.
TIMESHEET_LOOKBACK_DAYS = 17
KEY = ("emp_id", "survey_wave")

EXPECTED_SCHEMA = {
    "emp_id": "string",
    "survey_wave": "int",
    "snapshot_date": "date",
    "department": "string",
    "seniority_level": "string",
    "role": "string",
    "work_mode": "string",
    "manager_id": "string",
    "hourly_rate_eur": "double",
    "peer_median_hourly_rate_eur": "double",
    "compa_ratio": "double",
    "tenure_years": "double",
    "months_since_promotion": "double",
    "distance_km": "double",
    "direct_report_count": "bigint",
    "total_hours": "double",
    "days_worked": "bigint",
    "avg_daily_hours": "double",
    "weekend_work_days": "bigint",
    "weekend_hours": "double",
    "distinct_projects": "bigint",
    "has_survey_response": "boolean",
    "enps_score": "int",
    "enps_category": "string",
    **{c: "double" for c in DRIVER_COLUMNS.values()},
    "churned_within_quarter": "int",
    "label_churn_type": "string",
    "label_window_end": "date",
    "label_is_final": "boolean",
}


def employee_snapshot_features(calendar: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """SCD2-derived features of the employees active on each snapshot day."""
    population = population_at_snapshots(calendar, employees_scd2)
    peers = population.groupBy("survey_wave", "department", "seniority_level").agg(
        F.median("hourly_rate_eur").alias("peer_median_hourly_rate_eur")
    )
    reports = (
        population.where(F.col("manager_id").isNotNull())
        .groupBy("survey_wave", F.col("manager_id").alias("emp_id"))
        .agg(F.count("*").alias("direct_report_count"))
    )
    snapshot = F.col("snapshot_date")
    promoted_on = F.coalesce(F.col("last_promotion_date"), F.col("hire_date"))
    return (
        population.join(peers, ["survey_wave", "department", "seniority_level"], "left")
        .join(reports, ["survey_wave", "emp_id"], "left")
        .select(
            "emp_id",
            "survey_wave",
            "snapshot_date",
            "department",
            "seniority_level",
            "role",
            "work_mode",
            "manager_id",
            "hourly_rate_eur",
            "peer_median_hourly_rate_eur",
            F.round(F.col("hourly_rate_eur") / F.col("peer_median_hourly_rate_eur"), 4).alias(
                "compa_ratio"
            ),
            F.round(F.datediff(snapshot, F.col("hire_date")) / 365.25, 3).alias("tenure_years"),
            F.round(F.greatest(F.months_between(snapshot, promoted_on), F.lit(0.0)), 2).alias(
                "months_since_promotion"
            ),
            "distance_km",
            F.coalesce(F.col("direct_report_count"), F.lit(0))
            .cast("bigint")
            .alias("direct_report_count"),
            "horizon_end_date",
            "observed_until",
            "is_horizon_complete",
        )
    )


def timesheet_features(calendar: DataFrame, timesheets: DataFrame) -> DataFrame:
    """Early work-pattern features per `(emp_id, survey_wave)` (snapshot-bounded window)."""
    windows = calendar.select(
        "survey_wave",
        "snapshot_date",
        F.date_sub("snapshot_date", TIMESHEET_LOOKBACK_DAYS - 1).alias("_window_start"),
    )
    in_window = timesheets.join(
        F.broadcast(windows),
        F.col("work_date").between(F.col("_window_start"), F.col("snapshot_date"))
        & (F.col("_batch_date") <= F.col("snapshot_date")),
    )
    weekend = F.col("is_weekend")
    return (
        in_window.groupBy("emp_id", "survey_wave")
        .agg(
            F.sum("hours").alias("total_hours"),
            F.countDistinct("work_date").alias("days_worked"),
            F.countDistinct(F.when(weekend, F.col("work_date"))).alias("weekend_work_days"),
            F.sum(F.when(weekend, F.col("hours")).otherwise(0.0)).alias("weekend_hours"),
            F.countDistinct("project_id").alias("distinct_projects"),
        )
        .withColumn("avg_daily_hours", F.round(F.col("total_hours") / F.col("days_worked"), 3))
    )


def survey_features(responses: DataFrame, answers: DataFrame) -> DataFrame:
    """The wave's latest response per employee: Q01 eNPS and Q02-Q10 scores."""
    latest = latest_response_per_wave(responses)
    return latest.join(driver_scores_wide(answers), "survey_id", "left").select(
        "emp_id",
        "survey_wave",
        F.lit(True).alias("has_survey_response"),
        F.col("enps_score").cast("int").alias("enps_score"),
        "enps_category",
        *DRIVER_COLUMNS.values(),
    )


def build_employee_churn_features(
    employees_scd2: DataFrame,
    timesheets: DataFrame,
    responses: DataFrame,
    answers: DataFrame,
    watermark,
) -> DataFrame:
    calendar = survey_wave_calendar(responses, watermark).where(F.col("is_wave_closed"))
    features = (
        employee_snapshot_features(calendar, employees_scd2)
        .join(timesheet_features(calendar, timesheets), list(KEY), "left")
        .join(survey_features(responses, answers), list(KEY), "left")
        .join(first_termination(employees_scd2), "emp_id", "left")
    )
    for c in ("total_hours", "weekend_hours"):
        features = features.withColumn(c, F.coalesce(F.col(c), F.lit(0.0)))
    for c in ("days_worked", "weekend_work_days", "distinct_projects"):
        features = features.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("bigint"))

    # coalesce: no termination -> False (not NULL), so `label_is_final` never turns NULL.
    churned = F.coalesce(
        (F.col("termination_date") > F.col("snapshot_date"))
        & (F.col("termination_date") <= F.col("observed_until")),
        F.lit(False),
    )
    return (
        features.withColumn(
            "has_survey_response", F.coalesce(F.col("has_survey_response"), F.lit(False))
        )
        .withColumn(
            "churned_within_quarter",
            F.when(churned, F.lit(1)).when(F.col("is_horizon_complete"), F.lit(0)).cast("int"),
        )
        .withColumn("label_churn_type", F.when(churned, F.col("churn_type")))
        .withColumn("label_window_end", F.col("horizon_end_date"))
        .withColumn("label_is_final", F.col("is_horizon_complete") | churned)
        .select(*EXPECTED_SCHEMA)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict:
    ctx = GoldContext(spark, batch_date, lakehouse_root, run_id)
    responses = ctx.read_optional("silver", "silver_survey_responses", EMPTY_RESPONSES_DDL)
    answers = ctx.read_optional("silver", "silver_survey_answers", EMPTY_ANSWERS_DDL)
    scd2 = ctx.read("silver", "silver_employees_scd2")
    timesheets = ctx.read("silver", "silver_timesheets")
    watermark = silver_watermark(timesheets, ctx.batch_date)

    overwrite_table(
        build_employee_churn_features(scd2, timesheets, responses, answers, watermark).withColumn(
            "_gold_updated_at", F.current_timestamp()
        ),
        ctx.gold_path(TABLE),
    )

    written = ctx.read("gold", TABLE)
    total = written.count()
    # Leakage guard: nobody may already have left on/before their snapshot day.
    terminated_before = (
        written.join(first_termination(scd2), "emp_id")
        .where(F.col("termination_date") <= F.col("snapshot_date"))
        .count()
    )
    unlabeled_final = written.where(
        F.col("label_is_final") & F.col("churned_within_quarter").isNull()
    ).count()
    scope = ctx.dq_scope(TABLE)
    ctx.publish_checks(
        [
            check_expected_schema(written, EXPECTED_SCHEMA, **scope),
            check_not_null_columns(
                written, ["emp_id", "survey_wave", "snapshot_date", "compa_ratio"], **scope
            ),
            check_unique_key(written, list(KEY), **scope),
            check_ratio_threshold(
                terminated_before,
                total,
                check_name="terminated_before_snapshot",
                max_ratio=0.0,
                severity="ERROR",
                **scope,
            ),
            check_ratio_threshold(
                unlabeled_final,
                total,
                check_name="final_label_not_null",
                max_ratio=0.0,
                severity="ERROR",
                **scope,
            ),
            check_value_range(written, "tenure_years", min_value=0, **scope),
            check_value_range(written, "avg_daily_hours", min_value=0, max_value=24, **scope),
            check_value_range(written, "enps_score", min_value=0, max_value=10, **scope),
            check_value_range(
                written, "compa_ratio", min_value=0.2, max_value=5, severity="WARN", **scope
            ),
        ]
    )
    waves = sorted(r[0] for r in written.select("survey_wave").distinct().collect())
    return {
        "watermark": watermark.isoformat(),
        "closed_waves": waves,
        TABLE: total,
        "final_labels": written.where("label_is_final").count(),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
