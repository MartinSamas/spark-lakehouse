"""Train and evaluate a churn model on `gold_employee_churn_features` (Spark MLlib).

Out-of-time evaluation: snapshots are point-in-time cuts of the same population, so a random
split would leak (the same employee, a few weeks apart, on both sides). The model is trained
only on snapshots whose label was **fully known on the test cut**
(`snapshot_date + horizon_days <= test_cut`) and evaluated on the test cut, which is how it would
be used in production and on the 70-day holdout. A closer snapshot would leak: an employee who
leaves after the test cut would be a positive in both training and test labels.

- Population and features come only from the Gold table (no Silver access, no leakage): label
  columns (`churned_within_quarter`, `churn_type_label`, `label_complete`), identifiers
  (`emp_id`, `manager_id`) and snapshot bookkeeping are excluded.
- Only snapshots with `label_complete = true` are used (90-day horizon fully observed).
- Survey features of non-respondents are NULL in Gold. They are imputed with the training
  median, and `responded_survey` keeps the information that they were missing.
- Models: L2 logistic regression (standardized; coefficients are interpretable) and gradient
  boosted trees (non-linear; impurity-based feature importances). Metrics: ROC-AUC and PR-AUC
  (churn is rare, so PR-AUC against the base rate is the more honest number).

Outputs (overwritten each run):
- `gold/gold_churn_model_metrics`: model x metric, with train/test cuts and row counts.
- `gold/gold_churn_feature_importance`: model x feature importance (rank 1 = strongest).

    docker compose exec spark-master python3 spark_jobs/ml/train_churn_model.py [--test-cut DATE]
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

LABEL = "label"
CATEGORICAL = ["department", "seniority_level", "work_mode"]
NUMERIC = [
    "hourly_rate_eur",
    "peer_median_hourly_rate_eur",
    "compa_ratio",
    "distance_km",
    "tenure_years",
    "months_since_promotion",
    "was_ever_promoted",
    "total_hours",
    "days_logged",
    "weekend_work_days",
    "weekend_hours",
    "avg_daily_hours",
    "responded_survey",
    "enps_score",
    "q02_work_life_balance",
    "q03_compensation_fairness",
    "q04_manager_support",
    "q05_career_growth",
    "q06_role_clarity",
    "q07_team_collaboration",
    "q08_tools_and_processes",
    "q09_leadership_vision",
    "q10_recognition",
]
SEED = 42


def labelled_snapshots(features: DataFrame) -> DataFrame:
    return features.filter(F.col("label_complete") & F.col("churned_within_quarter").isNotNull())


def prepare(df: DataFrame) -> DataFrame:
    numeric = [c for c in NUMERIC if c in df.columns]
    return df.select(
        "emp_id",
        "snapshot_date",
        *CATEGORICAL,
        *[F.col(c).cast("double").alias(c) for c in numeric],
        F.col("horizon_days"),
        F.col("churned_within_quarter").cast("double").alias(LABEL),
    )


def feature_pipeline(numeric: list[str]) -> list:
    imputed = [f"{c}__imp" for c in numeric]
    return [
        *[
            StringIndexer(inputCol=c, outputCol=f"{c}__idx", handleInvalid="keep")
            for c in CATEGORICAL
        ],
        OneHotEncoder(
            inputCols=[f"{c}__idx" for c in CATEGORICAL],
            outputCols=[f"{c}__ohe" for c in CATEGORICAL],
            handleInvalid="keep",
        ),
        Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
        VectorAssembler(
            inputCols=[f"{c}__ohe" for c in CATEGORICAL] + imputed, outputCol="raw_features"
        ),
    ]


def feature_names(model, df: DataFrame) -> list[str]:
    """Readable names for each slot of the assembled vector (one-hot levels included)."""
    attrs = model.transform(df.limit(1)).schema["raw_features"].metadata["ml_attr"]["attrs"]
    slots = sorted((a for group in attrs.values() for a in group), key=lambda a: a["idx"])
    return [a["name"].replace("__ohe_", "=").replace("__imp", "") for a in slots]


def train(train_df: DataFrame, numeric: list[str]) -> dict[str, object]:
    base = feature_pipeline(numeric)
    lr = Pipeline(
        stages=[
            *base,
            StandardScaler(inputCol="raw_features", outputCol="features", withMean=True),
            LogisticRegression(labelCol=LABEL, regParam=0.05, elasticNetParam=0.0, maxIter=100),
        ]
    )
    gbt = Pipeline(
        stages=[
            *base,
            GBTClassifier(
                labelCol=LABEL,
                featuresCol="raw_features",
                maxDepth=3,
                maxIter=60,
                stepSize=0.05,
                subsamplingRate=0.8,
                seed=SEED,
            ),
        ]
    )
    return {"logistic_regression": lr.fit(train_df), "gradient_boosted_trees": gbt.fit(train_df)}


def evaluate(model, test_df: DataFrame) -> dict[str, float]:
    scored = model.transform(test_df)
    out = {}
    for metric in ("areaUnderROC", "areaUnderPR"):
        out[metric] = BinaryClassificationEvaluator(
            labelCol=LABEL, rawPredictionCol="rawPrediction", metricName=metric
        ).evaluate(scored)
    return out


def importances(name: str, model, names: list[str]) -> list[tuple[str, float]]:
    last = model.stages[-1]
    if name == "logistic_regression":
        values = [float(v) for v in last.coefficients]  # standardized: comparable magnitudes
    else:
        values = [float(v) for v in last.featureImportances.toArray()]
    return sorted(zip(names, values), key=lambda kv: abs(kv[1]), reverse=True)


def run(
    spark: SparkSession, test_cut: str | None = None, lakehouse_root: str | None = None
) -> dict[str, object]:
    root = get_lakehouse_root(lakehouse_root)
    features = spark.read.format("delta").load(
        join_path(root, "gold", "gold_employee_churn_features")
    )
    data = prepare(labelled_snapshots(features)).cache()
    cuts = sorted(str(r.snapshot_date) for r in data.select("snapshot_date").distinct().collect())
    if len(cuts) < 2:
        raise SystemExit(
            f"Need >= 2 labelled snapshots for out-of-time evaluation, found {cuts}. "
            "Add cuts with build_employee_churn_features.py --cut-date ... (at least "
            "horizon_days apart)"
        )
    test_cut = test_cut or cuts[-1]
    known_by_test_cut = F.date_add("snapshot_date", F.col("horizon_days")) <= F.lit(test_cut).cast(
        "date"
    )
    train_df = data.filter(known_by_test_cut)
    test_df = data.filter(F.col("snapshot_date") == F.lit(test_cut))
    if train_df.limit(1).count() == 0:
        raise SystemExit(f"No snapshot's label horizon ends on or before the test cut {test_cut}")
    numeric = [c for c in NUMERIC if c in data.columns]

    counts = {
        "train_rows": train_df.count(),
        "train_positives": int(train_df.agg(F.sum(LABEL)).first()[0] or 0),
        "test_rows": test_df.count(),
        "test_positives": int(test_df.agg(F.sum(LABEL)).first()[0] or 0),
    }
    train_cuts = ",".join(
        sorted(str(r.snapshot_date) for r in train_df.select("snapshot_date").distinct().collect())
    )
    models = train(train_df, numeric)

    trained_at = datetime.now(timezone.utc)
    metric_rows, importance_rows = [], []
    for name, model in models.items():
        scores = evaluate(model, test_df)
        scores["test_base_rate"] = counts["test_positives"] / max(counts["test_rows"], 1)
        for metric, value in scores.items():
            metric_rows.append(
                (name, metric, float(value), train_cuts, test_cut, *counts.values(), trained_at)
            )
        names = feature_names(model, train_df)
        for rank, (feature, value) in enumerate(importances(name, model, names), start=1):
            importance_rows.append((name, feature, value, rank, test_cut, trained_at))

    metrics = spark.createDataFrame(
        metric_rows,
        "model string, metric string, value double, train_snapshots string, "
        "test_snapshot string, train_rows long, train_positives long, test_rows long, "
        "test_positives long, trained_at timestamp",
    )
    imp = spark.createDataFrame(
        importance_rows,
        "model string, feature string, importance double, rank int, test_snapshot string, "
        "trained_at timestamp",
    )
    for df, table in (
        (metrics, "gold_churn_model_metrics"),
        (imp, "gold_churn_feature_importance"),
    ):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            join_path(root, "gold", table)
        )
    data.unpersist()
    return {"metrics": metric_rows, "importances": importance_rows, **counts}


def main() -> None:
    parser = argparse.ArgumentParser(description="Train/evaluate the churn model (Spark MLlib).")
    parser.add_argument("--test-cut", default=None, help="Snapshot used as out-of-time test set")
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--master", default=None)
    args = parser.parse_args()
    spark = get_spark_session("ml-train-churn-model", master=args.master)
    try:
        result = run(spark, args.test_cut, args.lakehouse_root)
        print(
            f"train {result['train_rows']} rows / {result['train_positives']} churned; "
            f"test {result['test_rows']} rows / {result['test_positives']} churned"
        )
        for model, metric, value, *_ in result["metrics"]:
            print(f"{model:24s} {metric:16s} {value:.4f}")
        for model, feature, value, rank, *_ in result["importances"]:
            if rank <= 10:
                print(f"{model:24s} #{rank:<2d} {feature:35s} {value:+.4f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
