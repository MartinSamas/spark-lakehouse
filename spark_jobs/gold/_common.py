"""Shared Gold helpers: point-in-time SCD2 joins, safe KPI arithmetic, rebuild & audit.

Conventions applied by every Gold job:
- Each mart is rebuilt from **all** of Silver and overwritten (`overwriteSchema`). A run is
  idempotent for a given Silver state, and re-running an old `batch_date` never shrinks a
  mart. `batch_date` scopes the `dq_audit_results` records (and readiness checks).
- Employee attributes are always taken point-in-time from `silver_employees_scd2`
  (closed `[valid_from, valid_to]`, open end `9999-12-31`).
- Ratios use `safe_div` (NULL instead of a division by zero); money is rounded to 2 dp.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Silver's context already resolves paths, reads tables and publishes DQ results.
from spark_jobs.silver._common import SilverContext as LakehouseContext  # noqa: F401
from spark_jobs.silver._common import overwrite_table, path_is_delta  # noqa: F401

WORKDAY_HOURS = 8.0


def pit_employee_join(
    df: DataFrame,
    date_column: str,
    employees_scd2: DataFrame,
    attributes: Sequence[str],
    how: str = "inner",
) -> DataFrame:
    """Join employee attributes valid on `date_column` (point-in-time, SCD2).

    Predicate: `df.emp_id = emp.emp_id AND df.<date> BETWEEN emp.valid_from AND emp.valid_to`.
    The dimension (~1.2k employees x versions) is broadcast.
    """
    emp = employees_scd2.select(
        F.col("emp_id").alias("_scd_emp_id"),
        F.col("valid_from").alias("_scd_valid_from"),
        F.col("valid_to").alias("_scd_valid_to"),
        *[F.col(a) for a in attributes],
    )
    return df.join(
        F.broadcast(emp),
        (F.col("emp_id") == F.col("_scd_emp_id"))
        & F.col(date_column).between(F.col("_scd_valid_from"), F.col("_scd_valid_to")),
        how,
    ).drop("_scd_emp_id", "_scd_valid_from", "_scd_valid_to")


def employees_as_of(employees_scd2: DataFrame, as_of: Column | str) -> DataFrame:
    """Return the SCD2 version of every employee valid on `as_of` (a date literal/column)."""
    as_of_col = F.to_date(F.lit(as_of)) if isinstance(as_of, str) else as_of
    return employees_scd2.filter(as_of_col.between(F.col("valid_from"), F.col("valid_to")))


def year_month(date_column: str) -> Column:
    return F.date_format(F.col(date_column), "yyyy-MM")


def safe_div(numerator: Column, denominator: Column) -> Column:
    """`numerator / denominator`, NULL when the denominator is 0 or NULL."""
    return F.when(denominator.isNull() | (denominator == 0), F.lit(None).cast("double")).otherwise(
        numerator / denominator
    )


def pct(numerator: Column, denominator: Column, digits: int = 2) -> Column:
    return F.round(safe_div(numerator, denominator) * 100, digits)


def money(column: Column) -> Column:
    return F.round(column, 2)


def data_end_date(ctx: LakehouseContext):
    """Latest loaded business date (max `_batch_date` of `silver_timesheets`), or None."""
    if not path_is_delta(ctx.spark, ctx.path("silver", "silver_timesheets")):
        return None
    return ctx.read("silver", "silver_timesheets").agg(F.max("_batch_date")).first()[0]


def publish_gold(
    ctx: LakehouseContext,
    table_name: str,
    df: DataFrame,
    partition_by: Sequence[str] = (),
) -> DataFrame:
    """Overwrite `gold/<table_name>` with a `_gold_updated_at` stamp; return the written table."""
    overwrite_table(
        df.withColumn("_gold_updated_at", F.current_timestamp()),
        ctx.path("gold", table_name),
        partition_by,
    )
    return ctx.read("gold", table_name)


def dq_common(ctx: LakehouseContext, table_name: str) -> dict:
    return dict(run_id=ctx.run_id, batch_date=ctx.batch_date, layer="gold", table_name=table_name)
