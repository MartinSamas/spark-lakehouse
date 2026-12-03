"""Gold point-in-time ML feature table `gold_employee_churn_features`.

Grain: `(emp_id, snapshot_date)`. The default snapshot is the leak-free cut at day 17
(`2026-01-17`, just after survey Wave 1); further cuts (`--cut-date`, repeatable) can be added
for out-of-time evaluation on the 70-day holdout without code changes.

Leakage rules (every feature uses only information available on `snapshot_date`):
- Population: employees whose SCD2 version valid on the cut has `is_active = true`.
- Attributes (`department`, `seniority_level`, `hourly_rate_eur`, `work_mode`, `distance_km`,
  `manager_id`, `hire_date`, `last_promotion_date`) come from that point-in-time version.
- `compa_ratio = hourly_rate_eur / median(hourly_rate_eur | department, seniority_level)`,
  the median computed over the cut-date population only.
- `tenure_years`, `months_since_promotion` (falls back to months since hire when never
  promoted) are measured at the cut.
- Timesheet features use `silver_timesheets` rows with `work_date` in the
  `LOOKBACK_DAYS` window ending on the cut **and** `_batch_date <= cut` (no late-arriving data):
  `avg_daily_hours` (hours / days logged), `total_hours`, `days_logged`, `weekend_work_days`,
  `weekend_hours`.
- Survey features come from each employee's latest response with `survey_date <= cut`
  (Wave 1 for the default cut): `enps_score`, `q02_<dimension>`..`q10_<dimension>`,
  `responded_survey`, `survey_wave_used`. Non-respondents keep NULL scores.

Target (never used as a feature): `churned_within_quarter = 1` when the employee's
`termination_date` falls in `(cut, cut + HORIZON_DAYS]`. While the horizon is not fully
observed (`label_complete = false`) a not-yet-churned employee gets NULL, never 0.
`churn_type_label` keeps the termination type for analysis.
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import build_result, check_column_range, check_not_null_columns, check_unique_key
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import (
    LakehouseContext,
    data_end_date,
    dq_common,
    employees_as_of,
    path_is_delta,
)

DEFAULT_CUT_DATE = "2026-01-17"  # Day 17, right after survey Wave 1 (2026-01-09..16).
HORIZON_DAYS = 90
LOOKBACK_DAYS = 17
DRIVER_QUESTIONS = tuple(f"Q{i:02d}" for i in range(2, 11))
TABLE = "gold_employee_churn_features"


def population_features(employees_scd2: DataFrame, cut: str) -> DataFrame:
    cut_col = F.to_date(F.lit(cut))
    population = (
        employees_as_of(employees_scd2, cut)
        .filter("is_active")
        .select(
            "emp_id",
            "department",
            "seniority_level",
            "hourly_rate_eur",
            "work_mode",
            "distance_km",
            "manager_id",
            "hire_date",
            "last_promotion_date",
        )
    )
    peer_median = population.groupBy("department", "seniority_level").agg(
        F.median("hourly_rate_eur").alias("peer_median_hourly_rate_eur")
    )
    return (
        population.join(peer_median, ["department", "seniority_level"], "left")
        .withColumn(
            "compa_ratio",
            F.round(F.col("hourly_rate_eur") / F.col("peer_median_hourly_rate_eur"), 4),
        )
        .withColumn("tenure_years", F.round(F.datediff(cut_col, "hire_date") / 365.25, 2))
        .withColumn(
            "months_since_promotion",
            F.round(F.months_between(cut_col, F.coalesce("last_promotion_date", "hire_date")), 1),
        )
        .withColumn("was_ever_promoted", F.col("last_promotion_date").isNotNull())
        .drop("hire_date", "last_promotion_date")
    )


def timesheet_features(timesheets: DataFrame, cut: str) -> DataFrame:
    cut_col = F.to_date(F.lit(cut))
    window = timesheets.filter(
        (F.col("work_date") <= cut_col)
        & (F.col("work_date") > F.date_sub(cut_col, LOOKBACK_DAYS))
        & (F.col("_batch_date") <= cut_col)
    )
    return (
        window.groupBy("emp_id")
        .agg(
            F.sum("hours").alias("total_hours"),
            F.countDistinct("work_date").alias("days_logged"),
            F.countDistinct(F.when(F.col("is_weekend"), F.col("work_date"))).alias(
                "weekend_work_days"
            ),
            F.sum(F.when(F.col("is_weekend"), F.col("hours")).otherwise(0.0)).alias(
                "weekend_hours"
            ),
        )
        .withColumn("avg_daily_hours", F.round(F.col("total_hours") / F.col("days_logged"), 2))
        .withColumn("total_hours", F.round("total_hours", 2))
        .withColumn("weekend_hours", F.round("weekend_hours", 2))
    )


def survey_features(responses: DataFrame, answers: DataFrame, cut: str) -> DataFrame:
    cut_col = F.to_date(F.lit(cut))
    latest = (
        responses.filter(F.col("survey_date") <= cut_col)
        .groupBy("emp_id")
        .agg(
            F.max_by(F.struct("survey_id", "enps_score", "survey_wave"), "submitted_ts").alias("r")
        )
        .select(
            "emp_id",
            F.col("r.survey_id").alias("survey_id"),
            F.col("r.enps_score").alias("enps_score"),
            F.col("r.survey_wave").alias("survey_wave_used"),
        )
    )
    names = {
        r.question_id: f"{r.question_id.lower()}_{r.dimension}"
        for r in answers.filter(F.col("question_id").isin(*DRIVER_QUESTIONS))
        .select("question_id", "dimension")
        .distinct()
        .collect()
    }
    scores = (
        answers.join(latest.select("survey_id"), "survey_id")
        .groupBy("survey_id")
        .pivot("question_id", list(DRIVER_QUESTIONS))
        .agg(F.first("numeric_score"))
    )
    for qid in DRIVER_QUESTIONS:
        scores = scores.withColumnRenamed(qid, names.get(qid, qid.lower()))
    return latest.join(scores, "survey_id", "left").drop("survey_id")


def churn_labels(employees_scd2: DataFrame, cut: str, data_end: date) -> tuple[DataFrame, bool]:
    """Per-employee churn flag observed in `(cut, min(cut + horizon, data_end)]`."""
    cut_d = date.fromisoformat(cut)
    horizon_end = cut_d + timedelta(days=HORIZON_DAYS)
    label_complete = data_end >= horizon_end
    observed_end = min(data_end, horizon_end)
    terminations = (
        employees_scd2.filter(F.col("termination_date").isNotNull())
        .groupBy("emp_id")
        .agg(F.max_by(F.struct("termination_date", "churn_type"), "valid_from").alias("t"))
        .select("emp_id", "t.termination_date", "t.churn_type")
    )
    churned = (F.col("termination_date") > F.lit(cut_d)) & (
        F.col("termination_date") <= F.lit(observed_end)
    )
    return terminations.withColumn("_churned", churned).select(
        "emp_id",
        "_churned",
        F.when(churned, F.col("churn_type")).alias("churn_type_label"),
    ), label_complete


def build_churn_features(
    employees_scd2: DataFrame,
    timesheets: DataFrame,
    responses: DataFrame | None,
    answers: DataFrame | None,
    cut: str,
    data_end: date,
) -> DataFrame:
    labels, label_complete = churn_labels(employees_scd2, cut, data_end)
    df = population_features(employees_scd2, cut).join(
        timesheet_features(timesheets, cut), "emp_id", "left"
    )
    if responses is not None and answers is not None:
        df = df.join(survey_features(responses, answers, cut), "emp_id", "left")
    else:
        df = df.withColumn("enps_score", F.lit(None).cast("long"))
    df = (
        df.fillna(0, subset=["days_logged", "weekend_work_days"])
        .fillna(0.0, subset=["total_hours", "weekend_hours"])
        .withColumn("responded_survey", F.col("enps_score").isNotNull())
        .join(labels, "emp_id", "left")
    )
    churned = F.coalesce(F.col("_churned"), F.lit(False))
    label = F.when(churned, 1).when(F.lit(label_complete), 0).otherwise(F.lit(None))
    return (
        df.withColumn("churned_within_quarter", label.cast("int"))
        .withColumn("label_complete", F.lit(label_complete))
        .withColumn("horizon_days", F.lit(HORIZON_DAYS))
        .withColumn("snapshot_date", F.to_date(F.lit(cut)))
        .drop("_churned")
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    cut_dates: tuple[str, ...] = (DEFAULT_CUT_DATE,),
) -> dict[str, object]:
    ctx = LakehouseContext(spark, batch_date, lakehouse_root, run_id)
    data_end = data_end_date(ctx)
    ready = [c for c in cut_dates if data_end is not None and data_end >= date.fromisoformat(c)]
    if not ready:
        return {TABLE: 0, "skipped": f"data loaded through {data_end}, before cut {cut_dates}"}

    scd2 = ctx.read("silver", "silver_employees_scd2")
    timesheets = ctx.read("silver", "silver_timesheets")
    has_surveys = path_is_delta(spark, ctx.path("silver", "silver_survey_responses"))
    responses = ctx.read("silver", "silver_survey_responses") if has_surveys else None
    answers = ctx.read("silver", "silver_survey_answers") if has_surveys else None

    snapshots = [
        build_churn_features(scd2, timesheets, responses, answers, cut, data_end) for cut in ready
    ]
    features = snapshots[0]
    for extra in snapshots[1:]:
        features = features.unionByName(extra, allowMissingColumns=True)

    cut_list = ", ".join(f"DATE '{c}'" for c in ready)
    (
        features.withColumn("_gold_updated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("snapshot_date")
        .option("replaceWhere", f"snapshot_date IN ({cut_list})")
        .save(ctx.path("gold", TABLE))
    )
    written = ctx.read("gold", TABLE).filter(f"snapshot_date IN ({cut_list})")

    common = dq_common(ctx, TABLE)
    leaked = (
        written.join(scd2.select("emp_id", "termination_date"), "emp_id")
        .filter(F.col("termination_date") <= F.col("snapshot_date"))
        .select("emp_id", "snapshot_date")
        .distinct()
        .count()
    )
    incomplete_labels = written.filter("label_complete AND churned_within_quarter IS NULL").count()
    ctx.publish_checks(
        [
            check_not_null_columns(written, ["emp_id", "snapshot_date"], **common),
            check_unique_key(written, ["emp_id", "snapshot_date"], **common),
            check_column_range(written, "compa_ratio", min_value=0.0001, **common),
            check_column_range(written, "avg_daily_hours", min_value=0, max_value=24, **common),
            check_column_range(written, "enps_score", min_value=0, max_value=10, **common),
            # Leakage guard: nobody already terminated on the cut date is in the population.
            build_result(
                check_name="no_terminated_employee_in_population",
                failed_count=leaked,
                total_count=written.count(),
                **common,
            ),
            build_result(
                check_name="label_present_when_horizon_observed",
                failed_count=incomplete_labels,
                total_count=written.count(),
                **common,
            ),
        ]
    )
    stats = written.agg(
        F.count("*").alias("rows"),
        F.sum("churned_within_quarter").alias("churned"),
        F.avg(F.col("responded_survey").cast("int")).alias("response_rate"),
    ).first()
    return {
        TABLE: stats.rows,
        "cuts": ready,
        "churned": stats.churned,
        "label_complete": bool(written.filter("label_complete").limit(1).count()),
        "survey_response_rate": round(stats.response_rate or 0, 3),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--cut-date",
        action="append",
        default=None,
        help=f"Snapshot cut date (repeatable). Default: {DEFAULT_CUT_DATE}.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")
    try:
        cuts = tuple(args.cut_date or [DEFAULT_CUT_DATE])
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id, cuts))
    finally:
        spark.stop()
