"""Refit the selected delta RF and export unscored test predictions."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jobs.train_rf import SEED

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("selected_run")
parser.add_argument("--horizon", type=int, choices=[1, 3, 7], required=True)
args = parser.parse_args()

spark = (SparkSession.builder.appName("Finalize delta RF")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
try:
    selected = Path(args.selected_run).expanduser().resolve()
    params = json.loads((selected / "params.json").read_text())
    assert params["target"] == "delta"
    lag_policy = params["lag_policy"]
    if lag_policy not in ("strict", "fill"):
        raise ValueError("Unsupported lag policy")
    row_flag = "strict_ok" if lag_policy == "strict" else "fill_ok"
    numeric = params["numeric_features"]
    categorical = params["categorical_features"]
    station_attributes = params.get("station_attributes", True)
    model_name = "rf" if station_attributes else "rf_no_static"
    temperatures = [c for c in numeric if c.startswith(("ts_", "ta_"))]
    root = params["features_dir"].rstrip("/")
    if root.rsplit("/", 1)[-1] != f"features_h{args.horizon}":
        raise ValueError("Horizon does not match selected feature directory")
    output = selected / "final_train_val"
    output.mkdir(exist_ok=False)

    def read(paths):
        df = (spark.read.option("basePath", root)
              .parquet(*[root + "/" + p for p in paths])
              .filter(F.col(row_flag)))
        for c in temperatures:
            v = F.col(c).cast("double")
            df = df.withColumn(c, F.when(
                F.isnan(v) | (F.abs(v) == float("inf")), F.lit(None)
            ).otherwise(v))
        invalid = F.col("date").isNull()
        for c in numeric + ["sm_mean"]:
            v = F.col(c).cast("double")
            if c not in temperatures:
                invalid = invalid | v.isNull() | F.isnan(v) | (F.abs(v) == float("inf"))
        if df.filter(invalid).limit(1).count():
            raise ValueError("Invalid required inputs")
        if df.groupBy("network", "station", "date").count().filter(
            "count > 1"
        ).limit(1).count():
            raise ValueError("Duplicate station-day keys")
        return df

    fit = read([
        "station_group=train/time_group=train",
        "station_group=val/time_group=train",
    ]).cache()
    if fit.filter(F.col("date") >= F.lit("2025-12-25").cast("date")).limit(1).count():
        raise ValueError("Refit contains gap/test targets")
    n_fit = fit.count()
    expected_fit = params["train_rows"] + params["validation_rows"]
    if lag_policy == "fill":
        if params.get("validation_population") != "strict":
            raise ValueError("Expected strict validation selection for fill run")
        expected_fit += params["extra_validation_rows"]
    assert n_fit == expected_fit, (n_fit, expected_fit)

    assembled = [
        c + "_imputed" if c in temperatures else c for c in numeric
    ] + [c + "_index" for c in categorical]
    stages = [Imputer(
        strategy="median", inputCols=temperatures,
        outputCols=[c + "_imputed" for c in temperatures]
    )] + [
        StringIndexer(inputCol=c, outputCol=c + "_index", handleInvalid="keep")
        for c in categorical
    ] + [VectorAssembler(inputCols=assembled, outputCol="features")]
    preprocessing = Pipeline(stages=stages).fit(fit)
    max_bins = max([32] + [
        len(m.labels) + 1 for m in preprocessing.stages if hasattr(m, "labels")
    ])
    forest = RandomForestRegressor(
        labelCol="label", numTrees=params["best_numTrees"],
        maxDepth=params["best_maxDepth"], maxBins=max_bins,
        featureSubsetStrategy="onethird", seed=SEED
    ).fit(preprocessing.transform(fit).withColumn(
        "label", F.col("sm_mean") - F.col("sm_mean_lag1")
    ))
    preprocessing.write().save((output / "preprocessing").as_uri())
    forest.write().save((output / "forest").as_uri())
    fit.unpersist()

    test = read([
        "station_group=train/time_group=test",
        "station_group=test/time_group=train",
        "station_group=test/time_group=test",
    ])
    test = test.withColumn(
        "cell", F.when(F.col("station_group") == "train", "T1_future")
        .when(F.col("time_group") == "train", "T2_new_stations")
        .otherwise("T3_both")
    )
    scored = forest.transform(preprocessing.transform(test)).withColumn(
        "pred", F.col("prediction") + F.col("sm_mean_lag1")
    )
    keys = ["network", "station", "date", "season", "climate_kg",
            "station_group", "time_group", "cell", "sm_mean"]
    rf = scored.select(*keys, "pred").withColumn("model", F.lit(model_name))
    persistence = test.select(
        *keys, F.col("sm_mean_lag1").alias("pred")
    ).withColumn("model", F.lit("persistence"))
    predictions = rf.unionByName(persistence).withColumn("horizon", F.lit(args.horizon))
    predictions.write.mode("errorifexists").partitionBy("model").parquet(
        (output / "predictions").as_uri()
    )
    saved = spark.read.parquet((output / "predictions").as_uri())
    assert saved.groupBy("network", "station", "date", "model").count().filter(
        "count > 1"
    ).limit(1).count() == 0
    if saved.filter(
        F.col("pred").isNull() | F.isnan("pred")
        | (F.abs(F.col("pred")) == float("inf"))
    ).limit(1).count():
        raise ValueError("Invalid exported predictions")
    saved.groupBy("cell", "model").count().orderBy("cell", "model").show()
    manifest = dict(
        selected_run=str(selected), features_dir=root,
        target_mode="delta", lag_policy=lag_policy, horizon=args.horizon,
        numeric_features=numeric, categorical_features=categorical,
        station_attributes=station_attributes, model=model_name,
        refit_rows=n_fit, refit_groups=["train/train", "val/train"],
        numTrees=params["best_numTrees"], maxDepth=params["best_maxDepth"],
        seed=SEED, maxBins=max_bins, test_metrics_computed=False,
        note="T1 retains original train stations; future val-station rows are omitted.",
    )
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print("DONE: final model and unscored predictions:", output)
finally:
    spark.stop()
