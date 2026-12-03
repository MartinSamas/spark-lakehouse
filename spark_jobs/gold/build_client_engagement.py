"""Gold mart `gold_client_engagement`.

Grain: `(client_id, client_tier, event_type, event_date)` from `silver_crm_events`.

Metrics:
- `event_count`
- `avg_api_latency_ms`: mean `latency_ms` of `api_call` events (NULL for other types);
  `api_error_count`: `api_call` events with `status_code >= 500`.
- `critical_ticket_count`: `support_ticket` events with `severity = 'critical'`.
- `pipeline_arr_delta_eur`: sum of `arr_delta_eur` over `contract_renewal` events, and
  `weighted_arr_delta_eur` (x `probability`) for a risk-adjusted pipeline view.

Skew note: `VIP_CORP_001` holds ~45% of events, but this is a pure aggregation; Spark's
partial (map-side) aggregation collapses each key to one row per input partition before the
shuffle, so the hot key does not create a straggler task here (the skewed *join* is handled in
Silver).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import build_result, check_column_range, check_not_null_columns, check_unique_key
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold._common import LakehouseContext, dq_common, money, publish_gold

KEY = ["client_id", "client_tier", "event_type", "event_date"]


def build_client_engagement(events: DataFrame) -> DataFrame:
    is_api = F.col("event_type") == "api_call"
    is_renewal = F.col("event_type") == "contract_renewal"
    return events.groupBy(*KEY).agg(
        F.count("*").alias("event_count"),
        F.round(F.avg(F.when(is_api, F.col("latency_ms"))), 1).alias("avg_api_latency_ms"),
        F.sum((is_api & (F.col("status_code") >= 500)).cast("int")).alias("api_error_count"),
        F.sum(F.col("is_critical_ticket").cast("int")).alias("critical_ticket_count"),
        money(F.sum(F.when(is_renewal, F.col("arr_delta_eur")))).alias("pipeline_arr_delta_eur"),
        money(F.sum(F.when(is_renewal, F.col("arr_delta_eur") * F.col("probability")))).alias(
            "weighted_arr_delta_eur"
        ),
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    ctx = LakehouseContext(spark, batch_date, lakehouse_root, run_id)
    events = ctx.read("silver", "silver_crm_events")
    written = publish_gold(ctx, "gold_client_engagement", build_client_engagement(events))

    common = dq_common(ctx, "gold_client_engagement")
    total_events = written.agg(F.sum("event_count")).first()[0] or 0
    ctx.publish_checks(
        [
            check_not_null_columns(written, KEY, **common),
            check_unique_key(written, KEY, **common),
            check_column_range(written, "avg_api_latency_ms", min_value=0, **common),
            # Reconciliation: the mart must account for every Silver event.
            build_result(
                check_name="events_reconcile_with_silver",
                failed_count=abs(events.count() - total_events),
                total_count=total_events,
                **common,
            ),
        ]
    )
    return {"gold_client_engagement": written.count(), "events": total_events}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
