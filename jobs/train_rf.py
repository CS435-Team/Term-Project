"""Task #10: tune Random Forest using fixed train/validation partitions."""
import argparse
import csv
import json
import math
import time
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import SparkSession, functions as F

SEED = 435
NUMERIC = [
    "sm_mean_lag1", "sm_mean_lag3", "sm_mean_lag7",
    "ts_mean_lag1", "ts_mean_lag3", "ts_mean_lag7",
    "ta_mean_lag1", "ta_mean_lag3", "ta_mean_lag7",
    "p_sum_1d", "p_sum_3d", "p_sum_7d", "has_precip",
    "sd_mean_lag1", "sweq_mean_lag1", "has_snow",
    "doy_sin", "doy_cos",
    "latitude", "longitude", "elevation",
    "clay_fraction", "sand_fraction", "silt_fraction",
]
CATEGORICAL = ["climate_kg", "landcover"]
TEMPERATURES = [c for c in NUMERIC if c.startswith(("ts_", "ta_"))]


def score(df, prediction):
    row = df.agg(
        F.count("*").alias("n"),
        F.avg(F.col(prediction) - F.col("sm_mean")).alias("bias"),
        F.avg(F.abs(F.col(prediction) - F.col("sm_mean"))).alias("mae"),
        F.sqrt(F.avg(
            F.pow(F.col(prediction) - F.col("sm_mean"), 2)
        )).alias("rmse"),
    ).first()
    result = row.asDict()
    if not result["n"] or any(
        result[k] is None or not math.isfinite(result[k])
        for k in ("mae", "rmse", "bias")
    ):
        raise ValueError("Empty or nonfinite evaluation")
    return result


def write_csv(path, rows):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("features_dir")
    parser.add_argument("out_dir", help="New local directory for results/models")
    parser.add_argument("--trees", nargs="+", type=int, default=[50, 100, 200])
    parser.add_argument("--depths", nargs="+", type=int, default=[5, 10, 15])
    parser.add_argument("--target-mode", choices=["direct", "delta"],
                        default="direct")
    parser.add_argument("--lag-policy", choices=["strict", "fill"],
                        default="strict")
    parser.add_argument("--no-static", action="store_true",
                        help="Remove location, soil, climate and land-cover predictors")
    args = parser.parse_args()
    static_numeric = {
        "latitude", "longitude", "elevation",
        "clay_fraction", "sand_fraction", "silt_fraction",
    }
    numeric = [
        c for c in NUMERIC if not (args.no_static and c in static_numeric)
    ]
    categorical = [] if args.no_static else list(CATEGORICAL)
    if args.lag_policy == "fill":
        numeric = [
            c + "_fill" if c in ("sm_mean_lag3", "sm_mean_lag7") else c
            for c in numeric
        ] + ["sm_mean_lag3_age", "sm_mean_lag7_age"]
    row_flag = "strict_ok" if args.lag_policy == "strict" else "fill_ok"
    if any(t < 1 for t in args.trees):
        parser.error("Tree counts must be positive")
    if any(d < 1 or d > 30 for d in args.depths):
        parser.error("Depths must be between 1 and 30")
    output = Path(args.out_dir).expanduser()
    output.mkdir(parents=True, exist_ok=False)

    spark = (SparkSession.builder.appName("CS435 RF validation grid")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    train = val = None
    try:
        root = args.features_dir.rstrip("/")
        df = spark.read.option("basePath", root).parquet(
            root + "/station_group=train/time_group=train",
            root + "/station_group=val/time_group=train",
        )
        required = numeric + categorical + [
            "network", "station", "date", "sm_mean", "strict_ok", row_flag,
            "station_group", "time_group",
        ]
        missing = sorted(set(required) - set(df.columns))
        if missing:
            raise ValueError(f"Missing columns: {missing}")
        df = df.filter(F.col(row_flag))
        if df.filter(
            F.col("date").isNull()
            | (F.col("date") >= F.lit("2025-12-25").cast("date"))
            | (F.col("time_group") != "train")
        ).limit(1).count():
            raise ValueError("Invalid target dates or time labels")
        if df.groupBy("network", "station", "date").count().filter(
            "count > 1"
        ).limit(1).count():
            raise ValueError("Duplicate station-day keys")

        # Reject missing/nonfinite inputs except temperatures, which are imputed.
        invalid = F.lit(False)
        for name in numeric + ["sm_mean"]:
            value = F.col(name).cast("double")
            nonfinite = F.isnan(value) | (F.abs(value) == float("inf"))
            if name in TEMPERATURES:
                df = df.withColumn(
                    name, F.when(nonfinite, F.lit(None)).otherwise(value)
                )
            else:
                invalid = invalid | value.isNull() | nonfinite
        if df.filter(invalid).limit(1).count():
            raise ValueError("Missing/nonfinite required numeric inputs")

        train = df.filter("station_group = 'train'").cache()
        # Tune both lag treatments on the same strict validation population.
        val = df.filter(
            (F.col("station_group") == "val") & F.col("strict_ok")
        ).cache()
        extra_val = df.filter(
            (F.col("station_group") == "val") & ~F.col("strict_ok")
        )
        n_train, n_val = train.count(), val.count()
        if not n_train or not n_val:
            raise ValueError("Train and validation must both contain rows")
        if train.select("network", "station").distinct().join(
            val.select("network", "station").distinct(),
            ["network", "station"], "inner"
        ).limit(1).count():
            raise ValueError("Stations overlap between train and validation")

        imputed = [c + "_imputed" for c in TEMPERATURES]
        assembled = [
            c + "_imputed" if c in TEMPERATURES else c for c in numeric
        ] + [c + "_index" for c in categorical]
        stages = [
            Imputer(strategy="median", inputCols=TEMPERATURES,
                    outputCols=imputed),
        ]
        stages += [
            StringIndexer(inputCol=c, outputCol=c + "_index",
                          handleInvalid="keep")
            for c in categorical
        ]
        stages.append(VectorAssembler(
            inputCols=assembled, outputCol="features",
            handleInvalid="error",
        ))
        started = time.perf_counter()
        preprocessing = Pipeline(stages=stages).fit(train)
        preprocessing_seconds = time.perf_counter() - started
        preprocessing.write().save((output / "preprocessing").resolve().as_uri())
        label = (F.col("sm_mean") - F.col("sm_mean_lag1")
                 if args.target_mode == "delta" else F.col("sm_mean"))
        x_train = preprocessing.transform(train).withColumn(
            "label", label
        ).select("features", "label").cache()
        x_val = preprocessing.transform(val).select(
            "features", "sm_mean", "sm_mean_lag1"
        ).cache()
        x_train.count()
        x_val.count()

        max_bins = max(
            [32] + [len(m.labels) + 1 for m in preprocessing.stages
                    if hasattr(m, "labels")]
        )
        baseline = score(x_val, "sm_mean_lag1")
        write_csv(output / "persistence_validation.csv", [baseline])
        rows, best, best_mae = [], None, float("inf")
        for trees in args.trees:
            for depth in args.depths:
                started = time.perf_counter()
                model = RandomForestRegressor(
                    labelCol="label", featuresCol="features",
                    numTrees=trees, maxDepth=depth, maxBins=max_bins,
                    featureSubsetStrategy="onethird", seed=SEED,
                ).fit(x_train)
                fit_seconds = time.perf_counter() - started
                predictions = model.transform(x_val)
                if args.target_mode == "delta":
                    predictions = predictions.withColumn(
                        "prediction",
                        F.col("prediction") + F.col("sm_mean_lag1")
                    )
                metrics = score(predictions, "prediction")
                row = dict(
                    numTrees=trees, maxDepth=depth,
                    training_seconds=fit_seconds, **metrics
                )
                rows.append(row)
                write_csv(output / "rf_grid.csv", rows)
                print(json.dumps(row), flush=True)
                if metrics["mae"] < best_mae:
                    best, best_mae = model, metrics["mae"]

        best.write().save((output / "best_forest").resolve().as_uri())
        if args.lag_policy == "fill":
            n_extra = extra_val.count()
            if n_extra:
                extra_predictions = best.transform(preprocessing.transform(extra_val))
                if args.target_mode == "delta":
                    extra_predictions = extra_predictions.withColumn(
                        "prediction",
                        F.col("prediction") + F.col("sm_mean_lag1")
                    )
                write_csv(output / "extra_validation.csv", [
                    dict(model="rf", **score(extra_predictions, "prediction")),
                    dict(model="persistence", **score(extra_val, "sm_mean_lag1")),
                ])
            print(f"Extra validation rows: {n_extra}", flush=True)
        write_csv(output / "importances.csv", sorted(
            [{"feature": c, "importance": float(v)}
             for c, v in zip(assembled, best.featureImportances)],
            key=lambda row: -row["importance"],
        ))
        params = dict(
            seed=SEED, lag_policy=args.lag_policy, target=args.target_mode,
            prediction_rule=("forest prediction + sm_mean_lag1"
                             if args.target_mode == "delta"
                             else "forest prediction"),
            train_rows=n_train, validation_rows=n_val,
            features_dir=root, numeric_features=numeric,
            validation_population="strict",
            extra_validation_rows=(n_extra if args.lag_policy == "fill" else 0),
            categorical_features=categorical,
            station_attributes=not args.no_static,
            best_numTrees=best.getNumTrees,
            best_maxDepth=best.getMaxDepth(),
            validation_mae=best_mae, persistence=baseline,
            max_bins=max_bins, spark_version=spark.version,
            master=spark.sparkContext.master,
            preprocessing_seconds=preprocessing_seconds,
            final_refit=False, test_scored=False,
        )
        (output / "params.json").write_text(json.dumps(params, indent=2))
        print("DONE:", output, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
