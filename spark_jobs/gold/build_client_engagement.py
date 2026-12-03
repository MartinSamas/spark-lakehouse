"""Gold mart `gold_client_engagement`.

Grain `(client_id, client_tier, event_type, event_date)`, partitioned by `event_date`:
- `event_count`
- `avg_api_latency_ms`: mean `latency_ms` of `api_call` events (NULL for other types).
- `critical_ticket_count`: `support_ticket` events with `severity = critical`.
- `pipeline_arr_delta_eur`: sum of `arr_delta_eur` of `contract_renewal` events, plus
  `weighted_pipeline_arr_eur` (x `probability`) and `closed_won_arr_eur` (`stage = closed_won`).
  Amount columns are 0 (not NULL) for event types they do not apply to, so they stay additive.
- `client_name` is carried from the Silver enrichment (functionally dependent on `client_id`).

Skew (`VIP_CORP_001` ~45% of events): the aggregation needs no salting. Spark's hash
aggregate pre-aggregates map-side (partial aggregation), so each input partition ships at
most one row per `(client, tier, type, date)` group to the shuffle; the hot key collapses
before the exchange. The skew-sensitive enrichment join was already handled in Silver.

Incremental & idempotent: the event dates present in this batch's Silver partition (plus the
batch date itself) are recomputed from all Silver events and replaced (`replaceWhere`), so
late-arriving events re-aggregate their original day.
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
from spark_jobs.gold._common import GoldContext, money, touched_values, write_partitions

TABLE = "gold_client_engagement"
GRAIN = ("client_id", "client_tier", "event_type", "event_date")

EXPECTED_SCHEMA = {
    "client_id": "string",
    "client_tier": "string",
    "event_type": "string",
    "event_date": "date",
    "client_name": "string",
    "event_count": "bigint",
    "avg_api_latency_ms": "double",
    "critical_ticket_count": "bigint",
    "pipeline_arr_delta_eur": "double",
    "weighted_pipeline_arr_eur": "double",
    "closed_won_arr_eur": "double",
}


def build_client_engagement(events: DataFrame) -> DataFrame:
    """Daily client x event-type engagement metrics from `silver_crm_events`."""
    is_api = F.col("event_type") == "api_call"
    is_renewal = F.col("event_type") == "contract_renewal"
    arr = F.when(is_renewal, F.col("arr_delta_eur"))
    return (
        events.groupBy(*GRAIN)
        .agg(
            F.max("client_name").alias("client_name"),
            F.count("*").alias("event_count"),
            F.avg(F.when(is_api, F.col("latency_ms"))).alias("avg_api_latency_ms"),
            F.sum(F.coalesce(F.col("is_critical_ticket"), F.lit(False)).cast("int")).alias(
                "critical_ticket_count"
            ),
            F.sum(arr).alias("pipeline_arr_delta_eur"),
            F.sum(arr * F.col("probability")).alias("weighted_pipeline_arr_eur"),
            F.sum(F.when(F.col("stage") == "closed_won", arr)).alias("closed_won_arr_eur"),
        )
        .withColumn("avg_api_latency_ms", F.round("avg_api_latency_ms", 2))
        .withColumn("critical_ticket_count", F.col("critical_ticket_count").cast("bigint"))
        .withColumn(
            "pipeline_arr_delta_eur", money(F.coalesce("pipeline_arr_delta_eur", F.lit(0.0)))
        )
        .withColumn(
            "weighted_pipeline_arr_eur", money(F.coalesce("weighted_pipeline_arr_eur", F.lit(0.0)))
        )
        .withColumn("closed_won_arr_eur", money(F.coalesce("closed_won_arr_eur", F.lit(0.0))))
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
    events_all = ctx.read("silver", "silver_crm_events")

    if full_refresh:
        dates = touched_values(events_all, F.col("event_date"))
    else:
        batch = events_all.where(F.col("_batch_date") == F.lit(ctx.batch_date))
        dates = {ctx.batch_date} | touched_values(batch, F.col("event_date"))
    date_list = sorted(dates)
    events = events_all.where(F.col("event_date").cast("string").isin(date_list))

    write_partitions(
        build_client_engagement(events).withColumn("_gold_updated_at", F.current_timestamp()),
        ctx.gold_path(TABLE),
        "event_date",
        date_list,
        full_refresh=full_refresh,
    )

    written = ctx.read("gold", TABLE).where(F.col("event_date").cast("string").isin(date_list))
    silver = events.agg(F.count("*").alias("n"), F.sum(F.col("arr_delta_eur")).alias("arr")).first()
    gold = written.agg(
        F.count("*").alias("rows"),
        F.sum("event_count").alias("n"),
        F.sum("pipeline_arr_delta_eur").alias("arr"),
    ).first()
    scope = ctx.dq_scope(TABLE)
    ctx.publish_checks(
        [
            check_expected_schema(written, EXPECTED_SCHEMA, **scope),
            check_not_null_columns(written, list(GRAIN), **scope),
            check_unique_key(written, list(GRAIN), **scope),
            check_reconciliation(
                silver["n"], gold["n"], check_name="reconcile_event_count", **scope
            ),
            check_reconciliation(
                silver["arr"],
                gold["arr"],
                check_name="reconcile_pipeline_arr_delta_eur",
                abs_tolerance=0.01 * max(gold["rows"], 1),
                **scope,
            ),
            check_value_range(written, "event_count", min_value=1, **scope),
            check_value_range(written, "avg_api_latency_ms", min_value=0, **scope),
        ]
    )
    return {"event_dates": len(date_list), TABLE: gold["rows"]}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--full-refresh", action="store_true", help="Recompute and overwrite all event dates."
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id, args.full_refresh))
    finally:
        spark.stop()
