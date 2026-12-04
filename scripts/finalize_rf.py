"""Refit the selected h1 strict delta RF and export unscored test predictions."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jobs.train_rf import NUMERIC, CATEGORICAL, TEMPERATURES, SEED

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("Finalize h1 strict delta RF")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
try:
    selected = Path.home() / "cs435-rf/h1-strict-delta-grid-20261204T043747Z"
    params = json.loads((selected / "params.json").read_text())
    assert params["target"] == "delta"
    root = (Path.home() / "cs435-data/task6-h1-review/features_h1").as_uri()
    output = selected / "final_train_val"
    output.mkdir(exist_ok=False)

    def read(paths):
        df = (spark.read.option("basePath", root)
              .parquet(*[root + "/" + p for p in paths])
              .filter(F.col("strict_ok")))
        for c in TEMPERATURES:
            v = F.col(c).cast("double")
            df = df.withColumn(c, F.when(
                F.isnan(v) | (F.abs(v) == float("inf")), F.lit(None)
            ).otherwise(v))
        invalid = F.col("date").isNull()
        for c in NUMERIC + ["sm_mean"]:
            v = F.col(c).cast("double")
            if c not in TEMPERATURES:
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
    assert n_fit == params["train_rows"] + params["validation_rows"]

    assembled = [
        c + "_imputed" if c in TEMPERATURES else c for c in NUMERIC
    ] + [c + "_index" for c in CATEGORICAL]
    stages = [Imputer(
        strategy="median", inputCols=TEMPERATURES,
        outputCols=[c + "_imputed" for c in TEMPERATURES]
    )] + [
        StringIndexer(inputCol=c, outputCol=c + "_index", handleInvalid="keep")
        for c in CATEGORICAL
    ] + [VectorAssembler(inputCols=assembled, outputCol="features")]
    preprocessing = Pipeline(stages=stages).fit(fit)
    max_bins = max(32, *[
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
    rf = scored.select(*keys, "pred").withColumn("model", F.lit("rf"))
    persistence = test.select(
        *keys, F.col("sm_mean_lag1").alias("pred")
    ).withColumn("model", F.lit("persistence"))
    predictions = rf.unionByName(persistence).withColumn("horizon", F.lit(1))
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
        target_mode="delta", lag_policy="strict", horizon=1,
        refit_rows=n_fit, refit_groups=["train/train", "val/train"],
        numTrees=params["best_numTrees"], maxDepth=params["best_maxDepth"],
        seed=SEED, maxBins=max_bins, test_metrics_computed=False,
        note="T1 retains original train stations; future val-station rows are omitted.",
    )
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print("DONE: final model and unscored predictions:", output)
finally:
    spark.stop()
