"""Job D (stage 6): baselines and a random forest on the features table.

Runs on the Spark cluster, or in local mode (Colorado first).

Input
-----
FEATURES_DIR : Parquet from jobs/build_features.py, partitioned by
               split = train | val | test.

Output (small CSV files, for the report's tables and figures)
-------------------------------------------------------------
metrics.csv      model, split, group_by, group, n, mae, rmse, accuracy
importances.csv  feature, importance
params.csv       the settings of the run
OUT_DIR is a folder on the driver machine (plain files, written with Python).

Models
------
persistence : prediction = the last soil moisture known when the forecast is
              made: sm_mean_lag<h> for --horizon h (yesterday's for h = 1).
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

Horizon and the station-attributes test
---------------------------------------
--horizon h must match the features table (build_features.py --horizon h):
the lag columns are named after the true lag, lags_for(h) = (h, h+2, h+6).
--no-attributes leaves out ATTRIBUTE_NUMERIC and ATTRIBUTE_CATEGORICAL (soil
texture, climate class, land cover) and changes nothing else. The design's
third question compares the two runs:
    gain = (MAE without - MAE with) / MAE without        pass if gain > 0.10
Latitude, longitude and elevation stay in both runs: they say where the
station is, not what its soil or climate is. Edit LOCATION if the team reads
"attributes" more widely.

Missing feature values (handle_nulls)
-------------------------------------
The target and the soil moisture lags are never null (build_features.py
requires them). For the rest: add a 0/1 column saying "missing" per variable
(ts, ta, p), then fill the numeric nulls with 0. A tree can split on the
indicator, so "no rain gauge" (all of SNOTEL) is not read as "no rain".
Missing categories become the text "unknown".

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
        [--horizon {1,3,7}] [--no-attributes]
        [--task regression] [--trees 100] [--max-depth 10] [--partitions 48]
        [--final]
"""
from __future__ import annotations

import argparse
import csv
import os

from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TARGET = "sm_mean"
CLASS_LABEL = "climate_kg"          # label for --task classification
LAGS = (1, 3, 7)                    # same as build_features.py
HORIZONS = (1, 3, 7)

CALENDAR = ["doy_sin", "doy_cos"]
LOCATION = ["latitude", "longitude", "elevation"]
# The "station attributes" of the design's third question.
ATTRIBUTE_NUMERIC = ["clay_fraction", "sand_fraction", "silt_fraction"]
ATTRIBUTE_CATEGORICAL = ["climate_kg", "landcover"]
GROUP_BY = ["season", "network", "climate_kg"]   # metrics are broken down by these
UNKNOWN = "unknown"

DEFAULT_TREES = 100
DEFAULT_MAX_DEPTH = 10
DEFAULT_MAX_BINS = 32
SEED = 435
METRIC_COLUMNS = ["model", "split", "group_by", "group", "n", "mae", "rmse", "accuracy"]


def lags_for(horizon: int) -> tuple[int, ...]:
    """The lags a forecast made `horizon` days ahead may use (as in build_features.py)."""
    return tuple(horizon + k - 1 for k in LAGS)


def persistence_column(horizon: int) -> str:
    """The newest soil moisture known when the forecast is made."""
    return f"{TARGET}_lag{horizon}"


def missing_indicators(horizon: int) -> dict[str, str]:
    """indicator column -> the lag column whose null it reports."""
    return {"ts_missing": f"ts_mean_lag{horizon}",
            "ta_missing": f"ta_mean_lag{horizon}",
            "p_missing": f"p_sum_lag{horizon}"}


def numeric_features(horizon: int, use_attributes: bool) -> list[str]:
    """Numeric feature names for one horizon. A first guess; settle after the first runs."""
    newest, middle, oldest = lags_for(horizon)
    names = [f"sm_mean_lag{newest}", f"sm_mean_lag{middle}", f"sm_mean_lag{oldest}",
             f"ts_mean_lag{newest}", f"ta_mean_lag{newest}",
             f"p_sum_lag{newest}", f"p_sum_lag{middle}", f"p_sum_lag{oldest}"]
    names += list(missing_indicators(horizon)) + CALENDAR + LOCATION
    if use_attributes:
        names += ATTRIBUTE_NUMERIC
    return names


def categorical_features(use_attributes: bool, task: str) -> list[str]:
    """Categorical feature names. The class label is never a feature of its own task."""
    names = list(ATTRIBUTE_CATEGORICAL) if use_attributes else []
    if task == "classification":
        names = [name for name in names if name != CLASS_LABEL]
    return names


def build_spark(app_name: str = "ismn-train-rf") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def load_split(spark: SparkSession, features_dir: str, split: str,
               partitions: int | None = None) -> DataFrame:
    """Read one split; with `partitions`, spread it over that many partitions.

    A table of a few hundred MB loads as only a handful of partitions
    (128 MB each), which would leave most cores idle. The `split` filter
    reads one folder only. Caching happens in main(), after the feature
    columns are final.
    """
    frame = spark.read.parquet(features_dir).filter(F.col("split") == split)
    return frame.repartition(partitions) if partitions else frame


def handle_nulls(df: DataFrame, horizon: int) -> DataFrame:
    """Apply the rule for missing feature values. See the module docstring."""
    for indicator, source in missing_indicators(horizon).items():
        df = df.withColumn(indicator, F.col(source).isNull().cast("double"))
    numeric = [name for name in numeric_features(horizon, use_attributes=True)
               if name in df.columns]
    df = df.fillna(0.0, subset=numeric)
    return df.fillna(UNKNOWN, subset=sorted(set(ATTRIBUTE_CATEGORICAL + [CLASS_LABEL])))


def add_season(df: DataFrame) -> DataFrame:
    """Add `season` from month: DJF, MAM, JJA, SON."""
    month = F.col("month")
    return df.withColumn("season", F.when(month.isin(12, 1, 2), "DJF")
                                    .when(month.isin(3, 4, 5), "MAM")
                                    .when(month.isin(6, 7, 8), "JJA")
                                    .otherwise("SON"))


def build_pipeline(task: str, trees: int, max_depth: int, max_bins: int,
                   numeric: list[str], categorical: list[str]) -> Pipeline:
    """StringIndexer(s) -> VectorAssembler -> random forest.

    task = "regression"     : RandomForestRegressor, label TARGET
    task = "classification" : RandomForestClassifier, label CLASS_LABEL
                              (indexed as label_index)

    Notes
    -----
    - StringIndexer(handleInvalid="keep") so a class seen only in val or test
      does not crash the run.
    - The indexed columns carry "this is a category" in their metadata and
      VectorAssembler passes it on, so the forest splits them as categories.
      No one-hot encoding for trees. maxBins must be at least the largest
      number of categories plus one.
    - The seed is fixed so runs can be compared.
    """
    stages = []
    indexed = [f"{name}_index" for name in categorical]
    if categorical:
        stages.append(StringIndexer(inputCols=categorical, outputCols=indexed,
                                    handleInvalid="keep"))
    stages.append(VectorAssembler(inputCols=numeric + indexed, outputCol="features"))
    if task == "classification":
        stages.insert(0, StringIndexer(inputCol=CLASS_LABEL, outputCol="label_index",
                                       handleInvalid="keep"))
        forest = RandomForestClassifier(featuresCol="features", labelCol="label_index",
                                        numTrees=trees, maxDepth=max_depth,
                                        maxBins=max_bins, seed=SEED)
    else:
        forest = RandomForestRegressor(featuresCol="features", labelCol=TARGET,
                                       numTrees=trees, maxDepth=max_depth,
                                       maxBins=max_bins, seed=SEED)
    return Pipeline(stages=stages + [forest])


def build_linear_baseline(numeric: list[str]) -> Pipeline:
    """VectorAssembler (numeric features only) -> LinearRegression."""
    return Pipeline(stages=[
        VectorAssembler(inputCols=numeric, outputCol="features"),
        LinearRegression(featuresCol="features", labelCol=TARGET),
    ])


def predict_persistence(df: DataFrame, horizon: int) -> DataFrame:
    """Add prediction = the last known soil moisture. No model."""
    return df.withColumn("prediction", F.col(persistence_column(horizon)))


def evaluate(predictions: DataFrame, model_name: str, split: str,
             task: str = "regression") -> list[dict]:
    """MAE and RMSE (or accuracy) overall and for every column in GROUP_BY.

    Returns one dict per group with the METRIC_COLUMNS keys. Regression fills
    mae and rmse; classification fills accuracy. The predictions are cached
    for the few small aggregations and released again.
    """
    if task == "classification":
        scored = predictions.withColumn(
            "hit", (F.col("prediction") == F.col("label_index")).cast("double"))
        aggregates = [F.count("*").alias("n"), F.lit(None).cast("double").alias("mae"),
                      F.lit(None).cast("double").alias("rmse"), F.avg("hit").alias("accuracy")]
    else:
        scored = predictions.withColumn("error", F.col("prediction") - F.col(TARGET))
        aggregates = [F.count("*").alias("n"), F.avg(F.abs("error")).alias("mae"),
                      F.sqrt(F.avg(F.col("error") * F.col("error"))).alias("rmse"),
                      F.lit(None).cast("double").alias("accuracy")]
    scored = scored.select(*GROUP_BY, *[c for c in ("hit", "error") if c in scored.columns])
    scored.persist(StorageLevel.MEMORY_AND_DISK)

    rows: list[dict] = []
    for group_by in [None] + GROUP_BY:
        grouped = scored.groupBy(F.col(group_by).cast("string").alias("group")) \
            if group_by else scored.groupBy(F.lit("all").alias("group"))
        for row in grouped.agg(*aggregates).collect():
            rows.append({"model": model_name, "split": split, "group_by": group_by or "all",
                         "group": row["group"], "n": row["n"], "mae": row["mae"],
                         "rmse": row["rmse"], "accuracy": row["accuracy"]})
    scored.unpersist()
    rows.sort(key=lambda r: (GROUP_BY.index(r["group_by"]) + 1 if r["group_by"] != "all" else 0,
                             str(r["group"])))
    overall = rows[0]
    score = (f"accuracy {overall['accuracy']:.4f}" if task == "classification"
             else f"MAE {overall['mae']:.5f}  RMSE {overall['rmse']:.5f}")
    print(f"{model_name:>12} on {split:<5} n={overall['n']:>10,}  {score}")
    return rows


def feature_importances(model: PipelineModel) -> list[tuple[str, float]]:
    """(feature, importance) from the fitted forest, largest first.

    Importances are in assembler order; match them back to the names.
    """
    assembler = next(stage for stage in model.stages if isinstance(stage, VectorAssembler))
    names = [name.removesuffix("_index") for name in assembler.getInputCols()]
    importances = model.stages[-1].featureImportances.toArray()
    return sorted(zip(names, (float(value) for value in importances)),
                  key=lambda pair: pair[1], reverse=True)


def write_results(metrics: list[dict], importances: list[tuple[str, float]],
                  params: dict, out_dir: str) -> None:
    """Write metrics.csv, importances.csv and params.csv to out_dir.

    The tables are tiny and already on the driver, so they are written as
    ordinary csv files (one real file each, not a folder of part files).
    """
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "metrics.csv"), "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=METRIC_COLUMNS)
        writer.writeheader()
        writer.writerows(metrics)
    with open(os.path.join(out_dir, "importances.csv"), "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["feature", "importance"])
        writer.writerows(importances)
    with open(os.path.join(out_dir, "params.csv"), "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["param", "value"])
        writer.writerows(sorted((key, value) for key, value in params.items()))
    print(f"wrote metrics.csv, importances.csv, params.csv to {out_dir}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("features_dir", help="Features Parquet from build_features.py.")
    parser.add_argument("out_dir", help="Where to write the result CSVs (driver machine).")
    parser.add_argument("--horizon", type=int, choices=HORIZONS, default=1,
                        help="Days ahead; must match the features table. Default 1.")
    parser.add_argument("--no-attributes", action="store_true",
                        help="Leave out soil texture, climate class and land cover.")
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
    use_attributes = not args.no_attributes
    numeric = numeric_features(args.horizon, use_attributes)
    categorical = categorical_features(use_attributes, args.task)

    def prepared(split: str, partitions: int | None = None) -> DataFrame:
        return add_season(handle_nulls(
            load_split(spark, args.features_dir, split, partitions), args.horizon))

    train = prepared("train", args.partitions)
    if persistence_column(args.horizon) not in train.columns:
        raise SystemExit(f"error: {args.features_dir} has no {persistence_column(args.horizon)} "
                         f"column. Was it built with --horizon {args.horizon}?")
    train.persist(StorageLevel.MEMORY_AND_DISK)      # the forest reads it about max-depth times
    scored_on = {"val": prepared("val")}
    if args.final:
        scored_on["test"] = prepared("test")

    forest = build_pipeline(args.task, args.trees, args.max_depth, args.max_bins,
                            numeric, categorical).fit(train)
    metrics: list[dict] = []
    for name, df in scored_on.items():
        metrics += evaluate(forest.transform(df), "forest", name, args.task)
    if args.task == "regression":
        linear = build_linear_baseline(numeric).fit(train)
        for name, df in scored_on.items():
            metrics += evaluate(linear.transform(df), "linear", name)
            metrics += evaluate(predict_persistence(df, args.horizon), "persistence", name)

    params = dict(vars(args))
    params.update(train_rows=train.count(), seed=SEED, target=TARGET,
                  numeric_features=" ".join(numeric),
                  categorical_features=" ".join(categorical),
                  persistence_column=persistence_column(args.horizon),
                  spark_version=spark.version, master=spark.sparkContext.master)
    write_results(metrics, feature_importances(forest), params, args.out_dir)
    train.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
