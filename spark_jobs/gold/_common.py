"""Shared Gold helpers: run context, Silver watermark, point-in-time joins, wave calendar.

Conventions applied by every Gold job (see `docs/architecture.md` section 8):
- Gold reads only Silver (never Bronze) and rebuilds marts deterministically from it, so a
  re-run of any `batch_date` is idempotent and an out-of-order backfill converges to the
  same result as an in-order one.
- Date-grained marts (`gold_project_profitability`, `gold_department_finance`,
  `gold_client_engagement`) are *incremental*: only the partitions touched by the batch's
  Silver rows (plus the batch's own month/day) are recomputed from all Silver history and
  replaced with Delta `replaceWhere`. `--full-refresh` recomputes and overwrites everything.
- Snapshot marts (`gold_hr_enps_analytics`, `gold_employee_churn_features`) are small and
  depend on the Silver watermark (attrition windows / churn labels mature daily), so they are
  fully rebuilt and overwritten on each run.
- The Silver *watermark* is the latest processed `_batch_date` of `silver_timesheets` (a
  mandatory daily table); open-ended SCD2 versions are clipped to it.
- Every job writes its checks to `dq_audit_results` with `layer = "gold"` and raises on a
  failed hard check (same `publish_checks` gate as Silver).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from spark_jobs.silver._common import SilverContext, overwrite_table, path_is_delta

GOLD_ZONE = "gold"

# Churn label / attrition horizon after a survey-wave snapshot ("within a quarter").
QUARTER_HORIZON_DAYS = 90
# Capacity assumption for billable utilization: 8 h per active employee per weekday.
STANDARD_DAILY_HOURS = 8.0

# Q02-Q10 Likert drivers (Q01 is the eNPS question itself) -> Gold column suffix.
DRIVER_QUESTIONS: dict[str, str] = {
    "Q02": "work_life_balance",
    "Q03": "compensation_fairness",
    "Q04": "manager_support",
    "Q05": "career_growth",
    "Q06": "role_clarity",
    "Q07": "team_collaboration",
    "Q08": "tools_and_processes",
    "Q09": "leadership_vision",
    "Q10": "recognition",
}
DRIVER_COLUMNS: dict[str, str] = {
    qid: f"{qid.lower()}_{dimension}" for qid, dimension in DRIVER_QUESTIONS.items()
}

# Schemas used when a Silver survey table does not exist yet (before the first pulse wave),
# so the survey-based marts still produce an empty, correctly typed table.
EMPTY_RESPONSES_DDL = (
    "survey_id string, emp_id string, submitted_ts timestamp, survey_date date, "
    "survey_wave int, enps_score bigint, enps_category string, overall_comment string, "
    "has_overall_comment boolean, _batch_date date"
)
EMPTY_ANSWERS_DDL = (
    "survey_id string, emp_id string, question_id string, dimension string, "
    "numeric_score bigint, written_answer string, has_written_comment boolean, "
    "survey_date date, survey_wave int, _batch_date date"
)


class GoldContext(SilverContext):
    """Paths, identifiers and DQ scope for one Gold job run."""

    def gold_path(self, table: str) -> str:
        return self.path(GOLD_ZONE, table)

    def dq_scope(self, table: str) -> dict:
        return dict(run_id=self.run_id, batch_date=self.batch_date, layer="gold", table_name=table)

    def read_optional(self, zone: str, table: str, empty_ddl: str) -> DataFrame:
        """Read a Delta table, or an empty frame with `empty_ddl` when it does not exist."""
        if path_is_delta(self.spark, self.path(zone, table)):
            return self.read(zone, table)
        return self.spark.createDataFrame([], empty_ddl)


# --------------------------------------------------------------------------- dates & writes


def money(column: Column | str) -> Column:
    """Round a EUR amount to cents."""
    return F.round(F.col(column) if isinstance(column, str) else column, 2)


def year_month(column: Column | str) -> Column:
    """`YYYY-MM` month key (string, used as partition column)."""
    return F.date_format(column, "yyyy-MM")


def silver_watermark(timesheets: DataFrame, fallback: str) -> date:
    """Latest processed Silver `_batch_date` (falls back to the run's batch date)."""
    latest = timesheets.agg(F.max("_batch_date")).first()[0]
    return latest or date.fromisoformat(fallback)


def touched_values(df: DataFrame, expr: Column) -> set[str]:
    """Distinct non-NULL string values of `expr` in `df` (e.g. months touched by a batch)."""
    rows = df.select(expr.cast("string").alias("_v")).where(F.col("_v").isNotNull()).distinct()
    return {r[0] for r in rows.collect()}


def write_partitions(
    df: DataFrame,
    path: str,
    partition_column: str,
    values: Iterable[str],
    *,
    full_refresh: bool = False,
) -> None:
    """Idempotently replace the `partition_column IN values` slice of a Gold table.

    With `full_refresh=True` the whole table is overwritten instead (schema may change).
    Rows outside `values` are dropped from `df` so `replaceWhere` can never reject the write.
    """
    if full_refresh:
        overwrite_table(df, path, partition_by=[partition_column])
        return
    wanted = sorted(set(values))
    if not wanted:
        return
    literals = ", ".join("'" + v.replace("'", "''") + "'" for v in wanted)
    (
        df.filter(F.col(partition_column).cast("string").isin(wanted))
        .write.format("delta")
        .mode("overwrite")
        .partitionBy(partition_column)
        .option("replaceWhere", f"{partition_column} IN ({literals})")
        .save(path)
    )


# --------------------------------------------------------------------------- SCD2 helpers


def point_in_time(
    facts: DataFrame,
    employees_scd2: DataFrame,
    date_column: str,
    attributes: Sequence[str],
    how: str = "left",
) -> DataFrame:
    """Attach the SCD2 `attributes` valid on each fact's `date_column` (closed intervals).

    `facts.emp_id = scd2.emp_id AND facts.<date> BETWEEN valid_from AND valid_to`. The SCD2
    dimension is small (one row per employee version), so it is broadcast: the range
    predicate is then evaluated map-side without shuffling the fact table.
    """
    dim = employees_scd2.select(
        F.col("emp_id").alias("_pit_emp_id"),
        F.col("valid_from").alias("_pit_valid_from"),
        F.col("valid_to").alias("_pit_valid_to"),
        *attributes,
    )
    condition = (F.col("emp_id") == F.col("_pit_emp_id")) & F.col(date_column).between(
        F.col("_pit_valid_from"), F.col("_pit_valid_to")
    )
    return facts.join(F.broadcast(dim), condition, how).drop(
        "_pit_emp_id", "_pit_valid_from", "_pit_valid_to"
    )


def first_termination(employees_scd2: DataFrame) -> DataFrame:
    """`(emp_id, termination_date, churn_type)` of each employee's first recorded departure."""
    w = Window.partitionBy("emp_id").orderBy("termination_date", "valid_from")
    return (
        employees_scd2.where(F.col("termination_date").isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .where(F.col("_rn") == 1)
        .select("emp_id", "termination_date", "churn_type")
    )


# --------------------------------------------------------------------------- survey waves


def survey_wave_calendar(responses: DataFrame, watermark: date) -> DataFrame:
    """One row per survey wave with its snapshot and outcome-horizon dates.

    - `snapshot_date` = day after the wave's last drop (`_batch_date`): Wave 1 (drops
      2026-01-09..16) -> 2026-01-17, the "day 17" feature cut-off.
    - A wave is closed once Silver has processed its snapshot day (watermark >= snapshot):
      that day had no drop for the wave, so its responses are final.
    - Outcomes (attrition, churn label) are observed in `(snapshot_date, horizon_end_date]`,
      clipped to the watermark (`observed_until`); `is_horizon_complete` marks final labels.
    """
    wm = F.lit(watermark)
    return (
        responses.where(F.col("survey_wave").isNotNull())
        .groupBy("survey_wave")
        .agg(
            F.min("_batch_date").alias("wave_start_date"),
            F.max("_batch_date").alias("wave_end_date"),
        )
        .withColumn("snapshot_date", F.date_add("wave_end_date", 1))
        .withColumn("is_wave_closed", F.col("snapshot_date") <= wm)
        .withColumn("horizon_end_date", F.date_add("snapshot_date", QUARTER_HORIZON_DAYS))
        .withColumn("observed_until", F.least(F.col("horizon_end_date"), wm))
        .withColumn("is_horizon_complete", wm >= F.col("horizon_end_date"))
    )


def latest_response_per_wave(responses: DataFrame) -> DataFrame:
    """Keep each employee's latest valid response per wave (no double counting in eNPS)."""
    w = Window.partitionBy("emp_id", "survey_wave").orderBy(
        F.col("submitted_ts").desc(), F.col("survey_id").desc()
    )
    return (
        responses.where(F.col("survey_wave").isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )


def driver_scores_wide(answers: DataFrame) -> DataFrame:
    """`survey_id` + one `qNN_<dimension>` score column per Q02-Q10 driver (double)."""
    wide = (
        answers.where(F.col("question_id").isin(*DRIVER_QUESTIONS))
        .groupBy("survey_id")
        .pivot("question_id", list(DRIVER_QUESTIONS))
        .agg(F.max("numeric_score"))
    )
    return wide.select(
        "survey_id",
        *[F.col(qid).cast("double").alias(name) for qid, name in DRIVER_COLUMNS.items()],
    )


def population_at_snapshots(calendar: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Employees active on each wave's `snapshot_date`, with their SCD2 attributes then.

    Joins the (tiny, broadcast) wave calendar to the SCD2 version valid on the snapshot day.
    """
    versions = employees_scd2.where(F.col("is_active"))
    return versions.join(
        F.broadcast(calendar),
        F.col("snapshot_date").between(F.col("valid_from"), F.col("valid_to"))
        & (F.col("hire_date") <= F.col("snapshot_date")),
        "inner",
    )
