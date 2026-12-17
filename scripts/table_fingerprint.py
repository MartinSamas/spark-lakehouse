"""Fingerprint every Delta table in the lakehouse to prove re-runs are idempotent.

For each table under `bronze/`, `silver/`, `silver_quarantine/`, `gold/` and `dq/` it records the
row count and an order-independent content hash (sum of per-row `xxhash64`), ignoring columns
that legitimately change on every run (`_ingested_at`, `_silver_updated_at`, `_gold_updated_at`,
`checked_at`, `run_id`). Re-running a batch date must leave every fingerprint unchanged.

    fp() { docker compose exec spark-master python3 scripts/table_fingerprint.py "$@"; }
    fp --out lakehouse/fp_before.json
    # ... re-run the pipeline for the same date ...
    fp --out lakehouse/fp_after.json
    fp --compare lakehouse/fp_before.json lakehouse/fp_after.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

ZONES = ("bronze", "silver", "silver_quarantine", "gold", "dq")
VOLATILE = {"_ingested_at", "_silver_updated_at", "_gold_updated_at", "checked_at", "run_id"}


def fingerprint(master: str | None) -> dict[str, dict]:
    from pyspark.sql import functions as F

    from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session

    spark = get_spark_session("table-fingerprint", master=master)
    root = Path(get_lakehouse_root())
    result: dict[str, dict] = {}
    try:
        for zone in ZONES:
            for table_dir in sorted((root / zone).glob("*/_delta_log")):
                name = f"{zone}/{table_dir.parent.name}"
                df = spark.read.format("delta").load(str(table_dir.parent))
                cols = [c for c in df.columns if c not in VOLATILE]
                row = df.agg(
                    F.count("*").alias("rows"),
                    F.sum(F.xxhash64(*cols).cast("decimal(38,0)")).alias("hash"),
                ).first()
                result[name] = {"rows": row["rows"], "hash": str(row["hash"])}
                print(f"{name:55s} {row['rows']:>10,}  {row['hash']}")
    finally:
        spark.stop()
    return result


def compare(before_path: str, after_path: str) -> int:
    before = json.loads(Path(before_path).read_text())
    after = json.loads(Path(after_path).read_text())
    changed = 0
    for name in sorted(before.keys() | after.keys()):
        b, a = before.get(name), after.get(name)
        if b != a:
            changed += 1
            print(f"CHANGED {name}: {b} -> {a}")
    print(f"{len(before)} tables compared, {changed} changed")
    return 1 if changed else 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", help="Write fingerprints to this JSON file")
    parser.add_argument("--compare", nargs=2, metavar=("BEFORE", "AFTER"))
    parser.add_argument("--master", default=None)
    args = parser.parse_args()
    if args.compare:
        sys.exit(compare(*args.compare))
    result = fingerprint(args.master)
    if args.out:
        Path(args.out).write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
