"""Gold mart `gold_hr_enps_analytics` (+ anonymized `gold_hr_survey_comments`).

Grain `(department, seniority_level, work_mode, survey_wave)`:
- Survey side: each employee's latest valid response in the wave (no double counting),
  segmented by the SCD2 attributes valid on the response's `survey_date`.
  * `respondent_count`, `promoter_count` (Q01 9-10), `passive_count` (7-8),
    `detractor_count` (0-6) -- kept so segments can be re-aggregated exactly.
  * `enps_score = (promoters - detractors) / respondents * 100` (passives count in the
    denominator), range [-100, 100]; `avg_enps_rating` = mean raw Q01 (0-10).
  * `avg_qNN_<dimension>`: mean Likert score (1-5) per Q02-Q10 driver.
- Workforce side, at the wave's `snapshot_date` (day after its last drop; day 17 for Wave 1):
  * `headcount`: employees active on the snapshot day, segmented by their attributes then.
  * `voluntary_leavers` / `involuntary_leavers`: of that headcount, first departures with
    `termination_date` in `(snapshot_date, snapshot_date + 90d]`, clipped to the Silver
    watermark (`attrition_observed_until`); `attrition_window_complete` marks final values.
  * `voluntary_attrition_rate` / `involuntary_attrition_rate` = leavers / headcount (0-1).
    Same horizon and population as the churn label in `gold_employee_churn_features`.
  * `response_rate = respondent_count / headcount`.
- Segments with headcount but no respondents (or vice versa) are kept (full outer join).

`gold_hr_survey_comments` (grain `(survey_id, question_id)`): every non-blank written answer
plus the overall comment (`question_id = 'OVERALL'`), with wave, survey date, segment
attributes and `enps_category` -- but **no `emp_id`**, so the dashboard can show filterable
comments without exposing who wrote them.

Both tables are small and depend on the watermark, so they are fully rebuilt each run.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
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
    DRIVER_COLUMNS,
    EMPTY_ANSWERS_DDL,
    EMPTY_RESPONSES_DDL,
    GoldContext,
    driver_scores_wide,
    first_termination,
    latest_response_per_wave,
    point_in_time,
    population_at_snapshots,
    silver_watermark,
    survey_wave_calendar,
)
from spark_jobs.silver._common import overwrite_table

TABLE = "gold_hr_enps_analytics"
COMMENTS_TABLE = "gold_hr_survey_comments"
SEGMENT = ("department", "seniority_level", "work_mode", "survey_wave")
SEGMENT_ATTRIBUTES = ["department", "seniority_level", "work_mode"]
DRIVER_AVG_COLUMNS = [f"avg_{c}" for c in DRIVER_COLUMNS.values()]

EXPECTED_SCHEMA = {
    "department": "string",
    "seniority_level": "string",
    "work_mode": "string",
    "survey_wave": "int",
    "wave_start_date": "date",
    "wave_end_date": "date",
    "snapshot_date": "date",
    "respondent_count": "bigint",
    "promoter_count": "bigint",
    "passive_count": "bigint",
    "detractor_count": "bigint",
    "enps_score": "double",
    "avg_enps_rating": "double",
    **{c: "double" for c in DRIVER_AVG_COLUMNS},
    "headcount": "bigint",
    "response_rate": "double",
    "voluntary_leavers": "bigint",
    "involuntary_leavers": "bigint",
    "voluntary_attrition_rate": "double",
    "involuntary_attrition_rate": "double",
    "attrition_observed_until": "date",
    "attrition_window_complete": "boolean",
}
COMMENTS_SCHEMA = {
    "survey_id": "string",
    "question_id": "string",
    "survey_wave": "int",
    "survey_date": "date",
    "department": "string",
    "seniority_level": "string",
    "work_mode": "string",
    "enps_category": "string",
    "dimension": "string",
    "numeric_score": "bigint",
    "comment_text": "string",
}
_COUNT_COLUMNS = (
    "respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    "headcount",
    "voluntary_leavers",
    "involuntary_leavers",
)


def _share(numerator: str, denominator: str, scale: float = 1.0, digits: int = 4) -> F.Column:
    return F.when(
        F.col(denominator) > 0,
        F.round(F.col(numerator) / F.col(denominator) * scale, digits),
    )


def respondent_segments(
    responses: DataFrame, answers: DataFrame, employees_scd2: DataFrame
) -> DataFrame:
    """eNPS and driver averages per segment and wave."""
    latest = latest_response_per_wave(responses)
    scored = latest.join(driver_scores_wide(answers), "survey_id", "left")
    located = point_in_time(scored, employees_scd2, "survey_date", SEGMENT_ATTRIBUTES)
    category = F.col("enps_category")
    return located.groupBy(*SEGMENT).agg(
        F.count("*").alias("respondent_count"),
        F.sum((category == "Promoter").cast("int")).alias("promoter_count"),
        F.sum((category == "Passive").cast("int")).alias("passive_count"),
        F.sum((category == "Detractor").cast("int")).alias("detractor_count"),
        F.round(F.avg("enps_score"), 2).alias("avg_enps_rating"),
        *[F.round(F.avg(c), 3).alias(f"avg_{c}") for c in DRIVER_COLUMNS.values()],
    )


def headcount_attrition(calendar: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Snapshot headcount and leavers within the observed horizon, per segment and wave."""
    population = population_at_snapshots(calendar, employees_scd2).select(
        "emp_id", *SEGMENT, "snapshot_date", "observed_until"
    )
    outcome = population.join(first_termination(employees_scd2), "emp_id", "left")
    left = (F.col("termination_date") > F.col("snapshot_date")) & (
        F.col("termination_date") <= F.col("observed_until")
    )
    return outcome.groupBy(*SEGMENT).agg(
        F.count("*").alias("headcount"),
        F.sum((left & (F.col("churn_type") == "voluntary")).cast("int")).alias("voluntary_leavers"),
        F.sum((left & (F.col("churn_type") == "involuntary")).cast("int")).alias(
            "involuntary_leavers"
        ),
    )


def build_hr_enps_analytics(
    responses: DataFrame, answers: DataFrame, employees_scd2: DataFrame, watermark
) -> DataFrame:
    calendar = survey_wave_calendar(responses, watermark)
    combined = respondent_segments(responses, answers, employees_scd2).join(
        headcount_attrition(calendar, employees_scd2), list(SEGMENT), "full_outer"
    )
    for c in _COUNT_COLUMNS:
        combined = combined.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("bigint"))
    wave_info = calendar.select(
        "survey_wave",
        "wave_start_date",
        "wave_end_date",
        "snapshot_date",
        F.col("observed_until").alias("attrition_observed_until"),
        F.col("is_horizon_complete").alias("attrition_window_complete"),
    )
    return (
        combined.join(F.broadcast(wave_info), "survey_wave", "left")
        .withColumn(
            "enps_score",
            F.when(
                F.col("respondent_count") > 0,
                F.round(
                    (F.col("promoter_count") - F.col("detractor_count"))
                    / F.col("respondent_count")
                    * 100,
                    2,
                ),
            ),
        )
        .withColumn("response_rate", _share("respondent_count", "headcount"))
        .withColumn("voluntary_attrition_rate", _share("voluntary_leavers", "headcount"))
        .withColumn("involuntary_attrition_rate", _share("involuntary_leavers", "headcount"))
        .select(*EXPECTED_SCHEMA)
    )


def build_survey_comments(
    responses: DataFrame, answers: DataFrame, employees_scd2: DataFrame
) -> DataFrame:
    """Anonymized written comments (answer-level + overall) with segment attributes."""
    answer_comments = answers.where(F.col("has_written_comment")).select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "survey_date",
        "question_id",
        "dimension",
        "numeric_score",
        F.col("written_answer").alias("comment_text"),
    )
    overall_comments = responses.where(F.col("has_overall_comment")).select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "survey_date",
        F.lit("OVERALL").alias("question_id"),
        F.lit("overall_comment").alias("dimension"),
        F.col("enps_score").cast("bigint").alias("numeric_score"),
        F.col("overall_comment").alias("comment_text"),
    )
    categories = responses.select("survey_id", "enps_category")
    comments = answer_comments.unionByName(overall_comments).join(categories, "survey_id", "left")
    return point_in_time(comments, employees_scd2, "survey_date", SEGMENT_ATTRIBUTES).select(
        *COMMENTS_SCHEMA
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
    watermark = silver_watermark(ctx.read("silver", "silver_timesheets"), ctx.batch_date)

    stamp = F.current_timestamp()
    overwrite_table(
        build_hr_enps_analytics(responses, answers, scd2, watermark).withColumn(
            "_gold_updated_at", stamp
        ),
        ctx.gold_path(TABLE),
    )
    overwrite_table(
        build_survey_comments(responses, answers, scd2).withColumn("_gold_updated_at", stamp),
        ctx.gold_path(COMMENTS_TABLE),
    )

    written = ctx.read("gold", TABLE)
    comments = ctx.read("gold", COMMENTS_TABLE)
    expected_respondents = latest_response_per_wave(responses).count()
    gold_respondents = written.agg(F.sum("respondent_count")).first()[0]
    scope = ctx.dq_scope(TABLE)
    comments_scope = ctx.dq_scope(COMMENTS_TABLE)
    ctx.publish_checks(
        [
            check_expected_schema(written, EXPECTED_SCHEMA, **scope),
            check_not_null_columns(written, list(SEGMENT), **scope),
            check_unique_key(written, list(SEGMENT), **scope),
            check_reconciliation(
                expected_respondents,
                gold_respondents,
                check_name="reconcile_respondent_count",
                **scope,
            ),
            check_value_range(written, "enps_score", min_value=-100, max_value=100, **scope),
            check_value_range(
                written, "voluntary_attrition_rate", min_value=0, max_value=1, **scope
            ),
            check_value_range(
                written, "involuntary_attrition_rate", min_value=0, max_value=1, **scope
            ),
            *[
                check_value_range(written, c, min_value=1, max_value=5, **scope)
                for c in DRIVER_AVG_COLUMNS
            ],
            # Respondents are segmented on survey day, headcount on snapshot day: a few movers
            # can push a tiny segment above 100%, hence only a soft check.
            check_value_range(
                written, "response_rate", min_value=0, max_value=1, severity="WARN", **scope
            ),
            check_expected_schema(comments, COMMENTS_SCHEMA, **comments_scope),
            check_not_null_columns(
                comments, ["survey_id", "question_id", "comment_text"], **comments_scope
            ),
            check_unique_key(comments, ["survey_id", "question_id"], **comments_scope),
        ]
    )
    return {
        "watermark": watermark.isoformat(),
        TABLE: written.count(),
        COMMENTS_TABLE: comments.count(),
        "respondents": int(gold_respondents or 0),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-enps-analytics")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
