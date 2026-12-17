"""Benchmark the `crm_events` x `silver_clients` join under different skew strategies.

`VIP_CORP_001` owns ~45% of all CRM events. This script parses every Bronze `crm_events`
batch (all loaded days), joins it to `silver_clients` with each strategy and forces full
execution with the `noop` sink, then reads the join stage's task metrics from the Spark
REST API (driver UI, `/api/v1`) and writes them to `lakehouse/skew_benchmark.json` plus a
Markdown table for `docs/architecture.md` section 5.

Strategies:
- `sort_merge`: baseline shuffle sort-merge join, AQE disabled (raw skew).
- `aqe_skew`: sort-merge join with AQE skew-join splitting. AQE's default thresholds
  (skewed partition > 256MB) never trigger on a laptop-sized dataset, so they are lowered
  for the benchmark (`skewedPartitionThresholdInBytes=1MB`, factor 3, and
  `advisoryPartitionSizeInBytes=2MB`, the target size of the split chunks).
- `salted`: key salting with `SALT_BUCKETS` replicas of each client row.
- `broadcast`: `silver_clients` (300 rows) broadcast; no shuffle on the skewed key at all
  (the production choice in `transform_crm_events.py`).

Run inside the Spark container (event logs land in the History Server directory):

    docker compose exec spark-master python3 scripts/skew_benchmark.py --master 'local[4]'
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session  # noqa: E402
from spark_jobs.silver.transform_crm_events import (  # noqa: E402
    SALT_BUCKETS,
    join_clients,
    parse_events,
)

SHUFFLE_PARTITIONS = 32
STRATEGIES: dict[str, tuple[str, dict[str, str]]] = {
    # name: (join_clients strategy, session confs)
    "sort_merge": (
        "sort_merge",
        {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1"},
    ),
    "aqe_skew": (
        "sort_merge",
        {
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "1MB",
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3",
            # Skewed partitions are split into chunks of this size (default 64MB > our
            # whole hot partition, which would leave it unsplit).
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "2MB",
            "spark.sql.adaptive.coalescePartitions.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        },
    ),
    "salted": (
        "salted",
        {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1"},
    ),
    "broadcast": ("broadcast", {"spark.sql.adaptive.enabled": "false"}),
}


def _get(spark: SparkSession, path: str):
    base = spark.sparkContext.uiWebUrl.rstrip("/")
    app_id = spark.sparkContext.applicationId
    with urllib.request.urlopen(f"{base}/api/v1/applications/{app_id}{path}") as resp:
        return json.load(resp)


def _completed_stage_ids(spark: SparkSession) -> set[int]:
    return {s["stageId"] for s in _get(spark, "/stages?status=complete")}


def _join_stage_metrics(spark: SparkSession, new_stage_ids: set[int]) -> dict:
    """Metrics of the heaviest new stage: the join (largest shuffle read; else longest)."""
    stages = [s for s in _get(spark, "/stages?status=complete") if s["stageId"] in new_stage_ids]
    stage = max(stages, key=lambda s: (s["shuffleReadBytes"], s["executorRunTime"]))
    sid, attempt = stage["stageId"], stage["attemptId"]
    summary = _get(spark, f"/stages/{sid}/{attempt}/taskSummary?quantiles=0.5,1.0")
    read = summary["shuffleReadMetrics"]["readBytes"]
    run_ms = summary["executorRunTime"]
    duration_ms = None
    if stage.get("submissionTime") and stage.get("completionTime"):
        fmt = "%Y-%m-%dT%H:%M:%S.%f%Z"
        start = datetime.strptime(stage["submissionTime"], fmt)
        end = datetime.strptime(stage["completionTime"], fmt)
        duration_ms = int((end - start).total_seconds() * 1000)
    return {
        "stage_id": sid,
        "stage_name": stage["name"][:80],
        "num_tasks": stage["numTasks"],
        "stage_duration_ms": duration_ms,
        "task_run_ms_median": run_ms[0],
        "task_run_ms_max": run_ms[1],
        "max_over_median_run": round(run_ms[1] / run_ms[0], 1) if run_ms[0] else None,
        "shuffle_read_mb_median": round(read[0] / 1e6, 2),
        "shuffle_read_mb_max": round(read[1] / 1e6, 2),
        "stage_shuffle_read_mb": round(stage["shuffleReadBytes"] / 1e6, 2),
        "spill_memory_mb": round(stage["memoryBytesSpilled"] / 1e6, 2),
        "spill_disk_mb": round(stage["diskBytesSpilled"] / 1e6, 2),
    }


def run_strategy(
    spark: SparkSession, events: DataFrame, clients: DataFrame, name: str, repeats: int
) -> dict:
    strategy, confs = STRATEGIES[name]
    for key, value in confs.items():
        spark.conf.set(key, value)
    result: dict = {}
    for i in range(repeats):  # first run warms caches/JIT; the last one is reported
        before = _completed_stage_ids(spark)
        spark.sparkContext.setJobDescription(f"skew-benchmark {name} run {i + 1}")
        started = time.monotonic()
        join_clients(events, clients, strategy).write.format("noop").mode("overwrite").save()
        wall_s = round(time.monotonic() - started, 2)
        result = {"strategy": name, "wall_clock_s": wall_s, "confs": confs}
        result.update(_join_stage_metrics(spark, _completed_stage_ids(spark) - before))
    for key in confs:
        spark.conf.unset(key)
    return result


def to_markdown(results: list[dict], total_events: int, vip_events: int) -> str:
    cols = [r["strategy"] for r in results]
    rows = [
        ("Wall clock (s)", "wall_clock_s"),
        ("Join stage duration (ms)", "stage_duration_ms"),
        ("Tasks in join stage", "num_tasks"),
        ("Task run time median / max (ms)", None),
        ("Max / median task run time", "max_over_median_run"),
        ("Shuffle read per task median / max (MB)", None),
        ("Spill memory / disk (MB)", None),
    ]
    out = [
        f"Input: {total_events:,} CRM events, {vip_events:,} ({vip_events / total_events:.1%}) on "
        f"`VIP_CORP_001`; `spark.sql.shuffle.partitions={SHUFFLE_PARTITIONS}`, "
        f"salt buckets={SALT_BUCKETS}.",
        "",
        "| Metric | " + " | ".join(f"`{c}`" for c in cols) + " |",
        "| :--- | " + " | ".join(":---:" for _ in cols) + " |",
    ]
    for label, key in rows:
        if key:
            vals = [str(r.get(key)) for r in results]
        elif label.startswith("Task run"):
            vals = [f"{r['task_run_ms_median']:.0f} / {r['task_run_ms_max']:.0f}" for r in results]
        elif label.startswith("Shuffle"):
            vals = [f"{r['shuffle_read_mb_median']} / {r['shuffle_read_mb_max']}" for r in results]
        else:
            vals = [f"{r['spill_memory_mb']} / {r['spill_disk_mb']}" for r in results]
        out.append(f"| {label} | " + " | ".join(vals) + " |")
    return "\n".join(out)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default=None)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument(
        "--strategies", nargs="+", choices=list(STRATEGIES), default=list(STRATEGIES)
    )
    parser.add_argument("--output", default="lakehouse/skew_benchmark.json")
    args = parser.parse_args()

    spark = get_spark_session(
        "crm-skew-benchmark",
        master=args.master,
        shuffle_partitions=SHUFFLE_PARTITIONS,
        extra_conf={"spark.ui.enabled": "true"},
    )
    try:
        lakehouse = get_lakehouse_root()
        bronze = spark.read.format("delta").load(f"{lakehouse}/bronze/crm_events")
        clients = spark.read.format("delta").load(f"{lakehouse}/silver/silver_clients")
        # Materialise the parsed input once so every strategy measures only the join.
        events = parse_events(bronze).cache()
        total_events = events.count()
        vip_events = events.filter("client_id = 'VIP_CORP_001'").count()

        results = [
            run_strategy(spark, events, clients, name, args.repeats) for name in args.strategies
        ]
        payload = {
            "total_events": total_events,
            "vip_events": vip_events,
            "shuffle_partitions": SHUFFLE_PARTITIONS,
            "application_id": spark.sparkContext.applicationId,
            "results": results,
        }
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(payload, indent=2) + "\n")
        print(to_markdown(results, total_events, vip_events))
        print(f"\nSpark application id (History Server): {payload['application_id']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
