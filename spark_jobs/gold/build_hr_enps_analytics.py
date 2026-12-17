"""Gold mart `gold_hr_enps_analytics` (+ `gold_hr_enps_drivers`, `gold_hr_survey_comments`).

Grain: `(department, seniority_level, work_mode, survey_wave)`.

- Respondent attributes are taken point-in-time from `silver_employees_scd2` on `survey_date`.
- `respondent_count`, `promoter_count`, `passive_count`, `detractor_count` and
  `enps_score = (% Promoters - % Detractors)` (-100..+100, per `docs/SANITY_CHECKS.md`).
  Counts are stored so dashboards can roll cells up correctly (averaging cell-level eNPS or
  attrition percentages would weight small cells wrongly).
- `avg_q02_<dimension>` .. `avg_q10_<dimension>`: mean driver score per cell. The same data is
  in `gold_hr_enps_drivers` (one row per cell x question, with `answer_count`/`score_sum`)
  for driver breakdown charts and correct roll-ups.
- Attrition per wave: the cohort is every employee active on the wave's first survey day,
  placed in the cell of their attributes on that day; leavers are cohort members whose
  `termination_date` falls in `[wave_start, next_wave_start)` (the last wave runs to the latest
  loaded date). `voluntary_attrition_rate` / `involuntary_attrition_rate` = leavers by
  `churn_type` / cohort headcount * 100. `response_rate_pct` = respondents / headcount.
  `attrition_window_days` gives each wave's window length (the last wave's window is longer),
  so compare rates across waves per window day, not raw.
- `gold_hr_survey_comments`: one row per written overall comment with the respondent's
  point-in-time department / seniority / work mode and eNPS category, for the filterable
  comment view. `emp_id` is deliberately dropped: the reporting layer stays anonymous.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import build_result, check_column_range, check_not_null_columns, check_unique_key
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import (
    LakehouseContext,
    data_end_date,
    dq_common,
    path_is_delta,
    pct,
    pit_employee_join,
    publish_gold,
)

CELL = ["department", "seniority_level", "work_mode", "survey_wave"]
DRIVER_QUESTIONS = tuple(f"Q{i:02d}" for i in range(2, 11))
EMP_ATTRS = ["department", "seniority_level", "work_mode"]


def wave_windows(responses: DataFrame, data_end: str) -> DataFrame:
    """`survey_wave`, `wave_start`, `attrition_window_end` (exclusive) per wave."""
    w = Window.orderBy("survey_wave")
    return (
        responses.groupBy("survey_wave")
        .agg(F.min("survey_date").alias("wave_start"))
        .withColumn(
            "attrition_window_end",
            F.coalesce(F.lead("wave_start").over(w), F.date_add(F.lit(data_end).cast("date"), 1)),
        )
        # Windows differ in length (the last wave runs to the latest loaded date), so expose
        # it: attrition rates are only comparable across waves per window day.
        .withColumn("attrition_window_days", F.datediff("attrition_window_end", "wave_start"))
    )


def enps_cells(responses: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    return (
        pit_employee_join(responses, "survey_date", employees_scd2, EMP_ATTRS)
        .groupBy(*CELL)
        .agg(
            F.count("*").alias("respondent_count"),
            F.sum((F.col("enps_category") == "Promoter").cast("int")).alias("promoter_count"),
            F.sum((F.col("enps_category") == "Passive").cast("int")).alias("passive_count"),
            F.sum((F.col("enps_category") == "Detractor").cast("int")).alias("detractor_count"),
        )
        .withColumn(
            "enps_score",
            F.round(
                (F.col("promoter_count") - F.col("detractor_count"))
                / F.col("respondent_count")
                * 100,
                1,
            ),
        )
    )


def driver_cells(answers: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Long format: one row per cell x driver question."""
    return (
        pit_employee_join(
            answers.filter(F.col("question_id").isin(*DRIVER_QUESTIONS)),
            "survey_date",
            employees_scd2,
            EMP_ATTRS,
        )
        .groupBy(*CELL, "question_id", "dimension")
        .agg(
            F.count("*").alias("answer_count"),
            F.sum("numeric_score").alias("score_sum"),
        )
        .withColumn("avg_score", F.round(F.col("score_sum") / F.col("answer_count"), 2))
    )


def pivot_drivers(drivers: DataFrame) -> DataFrame:
    """Wide format: `avg_q02_work_life_balance`, ... per cell."""
    names = {
        r.question_id: f"avg_{r.question_id.lower()}_{r.dimension}"
        for r in drivers.select("question_id", "dimension").distinct().collect()
    }
    wide = (
        drivers.groupBy(*CELL)
        .pivot("question_id", list(DRIVER_QUESTIONS))
        .agg(F.first("avg_score"))
    )
    for qid in DRIVER_QUESTIONS:
        wide = wide.withColumnRenamed(qid, names.get(qid, f"avg_{qid.lower()}"))
    return wide


def attrition_cells(employees_scd2: DataFrame, windows: DataFrame) -> DataFrame:
    """Cohort headcount at wave start and leavers in the wave's window, per cell."""
    terminations = (
        employees_scd2.filter(F.col("termination_date").isNotNull())
        .groupBy("emp_id")
        .agg(F.max_by(F.struct("termination_date", "churn_type"), "valid_from").alias("t"))
        .select("emp_id", "t.termination_date", "t.churn_type")
    )
    cohort = (
        employees_scd2.filter("is_active")
        .join(
            F.broadcast(windows),
            F.col("wave_start").between(F.col("valid_from"), F.col("valid_to")),
        )
        .select("emp_id", *EMP_ATTRS, "survey_wave", "wave_start", "attrition_window_end")
        .join(terminations, "emp_id", "left")
    )
    in_window = (F.col("termination_date") >= F.col("wave_start")) & (
        F.col("termination_date") < F.col("attrition_window_end")
    )
    return cohort.groupBy(*CELL, "wave_start", "attrition_window_end").agg(
        F.count("*").alias("headcount_at_wave_start"),
        F.sum((in_window & (F.col("churn_type") == "voluntary")).cast("int")).alias(
            "voluntary_leavers"
        ),
        F.sum((in_window & (F.col("churn_type") == "involuntary")).cast("int")).alias(
            "involuntary_leavers"
        ),
    )


def survey_comments(responses: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Anonymous written comments with point-in-time respondent attributes."""
    return pit_employee_join(
        responses.filter(F.col("overall_comment").isNotNull()),
        "survey_date",
        employees_scd2,
        EMP_ATTRS,
    ).select(
        "survey_id",
        "survey_wave",
        "survey_date",
        *EMP_ATTRS,
        "enps_score",
        "enps_category",
        F.col("overall_comment").alias("comment"),
    )


def build_hr_enps(
    responses: DataFrame, answers: DataFrame, employees_scd2: DataFrame, data_end: str
) -> tuple[DataFrame, DataFrame]:
    """Return `(gold_hr_enps_analytics, gold_hr_enps_drivers)`."""
    drivers = driver_cells(answers, employees_scd2)
    windows = wave_windows(responses, data_end)
    mart = (
        attrition_cells(employees_scd2, windows)
        .join(enps_cells(responses, employees_scd2), CELL, "full_outer")
        .join(pivot_drivers(drivers), CELL, "left")
        .fillna(
            0,
            subset=[
                "respondent_count",
                "promoter_count",
                "passive_count",
                "detractor_count",
                "headcount_at_wave_start",
                "voluntary_leavers",
                "involuntary_leavers",
            ],
        )
        .withColumn(
            "voluntary_attrition_rate",
            pct(F.col("voluntary_leavers"), F.col("headcount_at_wave_start")),
        )
        .withColumn(
            "involuntary_attrition_rate",
            pct(F.col("involuntary_leavers"), F.col("headcount_at_wave_start")),
        )
        .withColumn(
            "response_rate_pct", pct(F.col("respondent_count"), F.col("headcount_at_wave_start"))
        )
        .drop("wave_start", "attrition_window_end")
        .join(windows, "survey_wave", "left")
    )
    return mart, drivers


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    ctx = LakehouseContext(spark, batch_date, lakehouse_root, run_id)
    if not path_is_delta(spark, ctx.path("silver", "silver_survey_responses")):
        return {"gold_hr_enps_analytics": 0, "skipped": "no survey wave loaded yet"}

    responses = ctx.read("silver", "silver_survey_responses")
    if responses.limit(1).count() == 0:
        return {"gold_hr_enps_analytics": 0, "skipped": "no survey wave loaded yet"}

    mart, drivers = build_hr_enps(
        responses,
        ctx.read("silver", "silver_survey_answers"),
        ctx.read("silver", "silver_employees_scd2"),
        str(data_end_date(ctx) or ctx.batch_date),
    )
    written = publish_gold(ctx, "gold_hr_enps_analytics", mart)
    drivers_w = publish_gold(ctx, "gold_hr_enps_drivers", drivers)
    scd2 = ctx.read("silver", "silver_employees_scd2")
    comments_w = publish_gold(ctx, "gold_hr_survey_comments", survey_comments(responses, scd2))

    common = dq_common(ctx, "gold_hr_enps_analytics")
    drivers_dq = dq_common(ctx, "gold_hr_enps_drivers")
    comments_dq = dq_common(ctx, "gold_hr_survey_comments")
    respondents = written.agg(F.sum("respondent_count")).first()[0] or 0
    unmatched = responses.count() - respondents
    ctx.publish_checks(
        [
            check_not_null_columns(written, CELL, **common),
            check_unique_key(written, CELL, **common),
            check_column_range(written, "enps_score", min_value=-100, max_value=100, **common),
            check_column_range(
                written, "voluntary_attrition_rate", min_value=0, max_value=100, **common
            ),
            check_column_range(
                written, "involuntary_attrition_rate", min_value=0, max_value=100, **common
            ),
            check_column_range(drivers_w, "avg_score", min_value=1, max_value=5, **drivers_dq),
            check_unique_key(drivers_w, [*CELL, "question_id"], **drivers_dq),
            check_unique_key(comments_w, ["survey_id"], **comments_dq),
            check_not_null_columns(comments_w, EMP_ATTRS, **comments_dq),
            # Every Silver response must land in a cell (point-in-time attributes found).
            build_result(
                check_name="respondents_reconcile_with_silver",
                failed_count=abs(unmatched),
                total_count=respondents,
                **common,
            ),
        ]
    )
    return {
        "gold_hr_enps_analytics": written.count(),
        "gold_hr_enps_drivers": drivers_w.count(),
        "gold_hr_survey_comments": comments_w.count(),
        "respondents": respondents,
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
