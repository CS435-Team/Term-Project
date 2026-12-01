"""Job D (stage 6): baselines and a random forest on the features table.

Runs on the Spark cluster, or in local mode (Colorado first).

Input
-----
FEATURES_DIR : Parquet from jobs/build_features.py, partitioned by
               split = train | val | test.

Output (small CSV files, for the report's tables and figures)
-------------------------------------------------------------
metrics.csv      model, split, group_by, group, n, mae, rmse
importances.csv  feature, importance
params.csv       the settings of the run

Models
------
persistence : prediction = yesterday's soil moisture (sm_mean_lag1).
              No training. The baseline every other model must beat.
linear      : Spark LinearRegression, the proposal's baseline.
forest      : Spark RandomForestRegressor, the primary model.
              (--task classification swaps in RandomForestClassifier with
              the climate class as label: the stretch goal.)

Metrics
-------
    MAE  = mean(|y - yhat|)
    RMSE = sqrt(mean((y - yhat)^2))
reported overall and per season, network and climate class.

How the forest trains, and what that costs
------------------------------------------
N rows, F features, B = maxBins, T trees, D = maxDepth, P partitions.
- Every feature is cut into at most B bins once.
- Level by level, each partition scans its rows and fills a histogram per
  tree node; the driver merges them and picks the splits.
- Work: about T * D * N * (F/3) bin updates for regression (a third of the
  features are tried at each node; sqrt(F) for classification).
- Data sent per pass: P * nodes * (F/3) * B * 3 numbers at most. Rows are
  never shuffled, only histograms.
- So: repartition the training table to 2-3 x the total cores and cache it.
  It is read about D times.

Things that bite
----------------
- Nulls: VectorAssembler fails on them by default. SNOTEL has no
  precipitation. Choose per feature: fill, drop the feature, or drop rows.
- Categorical features (climate class, land cover) need StringIndexer, and
  maxBins must be at least the largest number of categories.
- Never put the station name or id in the feature list.
- Tune on val. Touch test once, at the end.

Usage:
    spark-submit jobs/train_rf.py FEATURES_DIR OUT_DIR
        [--task regression] [--trees 100] [--max-depth 10] [--partitions 48]
"""
from __future__ import annotations

import argparse

from pyspark.ml import Pipeline, PipelineModel  # noqa: F401  (used once the TODOs are filled in)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: F401

TARGET = "sm_mean"
PERSISTENCE_COLUMN = "sm_mean_lag1"
CLASS_LABEL = "climate_kg"          # label for --task classification

NUMERIC_FEATURES = [
    "sm_mean_lag1", "sm_mean_lag3", "sm_mean_lag7",
    "ts_mean_lag1", "ta_mean_lag1", "p_sum_lag1", "p_sum_lag3", "p_sum_lag7",
    "doy_sin", "doy_cos", "latitude", "longitude", "elevation",
    "clay_fraction", "sand_fraction", "silt_fraction",
]   # TODO: a first guess; settle after looking at nulls per column
CATEGORICAL_FEATURES = ["climate_kg", "landcover"]
GROUP_BY = ["season", "network", "climate_kg"]   # metrics are broken down by these

DEFAULT_TREES = 100
DEFAULT_MAX_DEPTH = 10
DEFAULT_MAX_BINS = 32
SEED = 435


def build_spark(app_name: str = "ismn-train-rf") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    # TODO
    raise NotImplementedError


def load_split(spark: SparkSession, features_dir: str, split: str,
               partitions: int | None = None) -> DataFrame:
    """Read one split. For train: repartition to `partitions` and cache.

    A table of a few hundred MB loads as only a handful of partitions
    (128 MB each), which would leave most cores idle.
    """
    # TODO
    raise NotImplementedError


def handle_nulls(df: DataFrame) -> DataFrame:
    """Apply the chosen rule for missing feature values. See the docstring."""
    # TODO: decide per feature and record the choice in NOTES.md.
    raise NotImplementedError


def add_season(df: DataFrame) -> DataFrame:
    """Add `season` from month: DJF, MAM, JJA, SON."""
    # TODO
    raise NotImplementedError


def build_pipeline(task: str, trees: int, max_depth: int, max_bins: int) -> Pipeline:
    """StringIndexer(s) -> VectorAssembler -> random forest.

    task = "regression"     : RandomForestRegressor, label TARGET
    task = "classification" : RandomForestClassifier, label CLASS_LABEL
                              (indexed), and CLASS_LABEL removed from features

    Notes
    -----
    - StringIndexer(handleInvalid="keep") so a class seen only in val or test
      does not crash the run.
    - Tell the forest which features are categorical by indexing them; do not
      one-hot encode for trees.
    - Set the seed so runs can be compared.
    """
    # TODO
    raise NotImplementedError


def build_linear_baseline() -> Pipeline:
    """VectorAssembler (numeric features only) -> LinearRegression."""
    # TODO
    raise NotImplementedError


def predict_persistence(df: DataFrame) -> DataFrame:
    """Add prediction = PERSISTENCE_COLUMN. No model."""
    # TODO
    raise NotImplementedError


def evaluate(predictions: DataFrame, model_name: str, split: str) -> DataFrame:
    """MAE and RMSE overall and for every column in GROUP_BY.

    Returns rows: model, split, group_by, group, n, mae, rmse.
    One aggregation per grouping; no need for RegressionEvaluator.
    """
    # TODO
    raise NotImplementedError


def feature_importances(model: PipelineModel) -> list[tuple[str, float]]:
    """(feature, importance) from the fitted forest, largest first.

    Importances are in assembler order; match them back to the names.
    """
    # TODO
    raise NotImplementedError


def write_results(metrics: DataFrame, importances: list[tuple[str, float]],
                  params: dict, out_dir: str) -> None:
    """Write metrics.csv, importances.csv and params.csv to out_dir.

    The tables are tiny: coalesce(1) so each is one file.
    """
    # TODO
    raise NotImplementedError


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("features_dir", help="Features Parquet from build_features.py.")
    parser.add_argument("out_dir", help="Where to write the result CSVs.")
    parser.add_argument("--task", choices=("regression", "classification"),
                        default="regression")
    parser.add_argument("--trees", type=int, default=DEFAULT_TREES)
    parser.add_argument("--max-depth", type=int, default=DEFAULT_MAX_DEPTH)
    parser.add_argument("--max-bins", type=int, default=DEFAULT_MAX_BINS)
    parser.add_argument("--partitions", type=int, default=None,
                        help="Partitions for the training table: 2-3 x total cores.")
    parser.add_argument("--final", action="store_true",
                        help="Also score the test split. Use once, at the end.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_spark()

    train = add_season(handle_nulls(load_split(spark, args.features_dir, "train", args.partitions)))
    val = add_season(handle_nulls(load_split(spark, args.features_dir, "val")))
    scored_on = {"val": val}
    if args.final:
        scored_on["test"] = add_season(handle_nulls(load_split(spark, args.features_dir, "test")))

    forest = build_pipeline(args.task, args.trees, args.max_depth, args.max_bins).fit(train)
    results = [evaluate(forest.transform(df), "forest", name) for name, df in scored_on.items()]
    if args.task == "regression":
        linear = build_linear_baseline().fit(train)
        for name, df in scored_on.items():
            results.append(evaluate(linear.transform(df), "linear", name))
            results.append(evaluate(predict_persistence(df), "persistence", name))

    metrics = results[0]
    for more in results[1:]:
        metrics = metrics.unionByName(more)
    write_results(metrics, feature_importances(forest), vars(args), args.out_dir)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
