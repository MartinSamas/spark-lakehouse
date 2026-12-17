"""Tests for the out-of-time churn model trainer (`spark_jobs/ml/train_churn_model.py`)."""

from __future__ import annotations

import random
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("numpy", reason="pyspark.ml needs numpy")

from spark_jobs.common.spark_session import join_path  # noqa: E402
from spark_jobs.ml.train_churn_model import run  # noqa: E402

SCHEMA = (
    "emp_id string, snapshot_date date, department string, seniority_level string, "
    "work_mode string, compa_ratio double, enps_score double, responded_survey boolean, "
    "distance_km double, churned_within_quarter int, label_complete boolean, horizon_days int"
)


def _snapshot(cut: date, n: int, rng: random.Random, *, complete: bool = True) -> list[tuple]:
    """Churn is driven by a low compa_ratio; distance_km is pure noise."""
    rows = []
    for i in range(n):
        compa = rng.uniform(0.7, 1.3)
        churned = int(compa < 0.85 and rng.random() < 0.8) if complete else None
        responded = rng.random() < 0.8
        rows.append(
            (
                f"EMP_{i:04d}",
                cut,
                rng.choice(["Data", "Sales"]),
                rng.choice(["Junior", "Senior"]),
                rng.choice(["Remote", "Onsite"]),
                compa,
                float(rng.randint(0, 10)) if responded else None,
                responded,
                rng.uniform(1, 50),
                churned,
                complete,
                90,
            )
        )
    return rows


def test_model_is_trained_out_of_time_and_finds_the_signal(spark, tmp_path: Path) -> None:
    rng = random.Random(7)
    rows = (
        _snapshot(date(2026, 1, 17), 300, rng)  # label known by Apr 17
        + _snapshot(date(2026, 2, 28), 300, rng)  # label known by May 29
        + _snapshot(date(2026, 4, 30), 300, rng)  # label not yet known on the test cut: excluded
        + _snapshot(date(2026, 6, 1), 300, rng)  # test cut
        + _snapshot(date(2026, 7, 15), 300, rng, complete=False)  # unlabeled: never used
    )
    path = join_path(str(tmp_path), "gold", "gold_employee_churn_features")
    spark.createDataFrame(rows, SCHEMA).write.format("delta").save(path)

    result = run(spark, lakehouse_root=str(tmp_path))

    assert result["train_rows"] == 600 and result["test_rows"] == 300
    metrics = {(m, k): v for m, k, v, *_ in result["metrics"]}
    for model in ("logistic_regression", "gradient_boosted_trees"):
        assert metrics[(model, "areaUnderROC")] > 0.85
    top = {m: f for m, f, _, rank, *_ in result["importances"] if rank == 1}
    assert top == {"logistic_regression": "compa_ratio", "gradient_boosted_trees": "compa_ratio"}

    saved = spark.read.format("delta").load(
        join_path(str(tmp_path), "gold", "gold_churn_model_metrics")
    )
    assert {r.test_snapshot for r in saved.collect()} == {"2026-06-01"}
    assert {r.train_snapshots for r in saved.collect()} == {"2026-01-17,2026-02-28"}


def test_model_needs_two_labelled_snapshots(spark, tmp_path: Path) -> None:
    rows = _snapshot(date(2026, 1, 17), 50, random.Random(1))
    path = join_path(str(tmp_path), "gold", "gold_employee_churn_features")
    spark.createDataFrame(rows, SCHEMA).write.format("delta").save(path)
    with pytest.raises(SystemExit, match="2 labelled snapshots"):
        run(spark, lakehouse_root=str(tmp_path))
