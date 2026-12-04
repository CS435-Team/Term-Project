"""Export selected delta RF and persistence on strict validation rows."""
import argparse
import json
import math
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.regression import RandomForestRegressionModel
from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("selected_run")
parser.add_argument("--horizon", type=int, choices=[1, 3, 7], required=True)
args = parser.parse_args()

spark = (SparkSession.builder.appName("Export RF validation")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
try:
    run = Path(args.selected_run).expanduser().resolve()
    params = json.loads((run / "params.json").read_text())
    assert params["target"] == "delta"
    root = params["features_dir"].rstrip("/")
    if root.rsplit("/", 1)[-1] != f"features_h{args.horizon}":
        raise ValueError("Horizon does not match selected feature directory")
    preprocessing = PipelineModel.load((run / "preprocessing").as_uri())
    forest = RandomForestRegressionModel.load((run / "best_forest").as_uri())

    val = (spark.read.option("basePath", root)
           .parquet(root + "/station_group=val/time_group=train")
           .filter(F.col("strict_ok")))
    assert val.filter(
        F.col("date").isNull()
        | (F.col("date") >= F.lit("2025-12-25").cast("date"))
    ).limit(1).count() == 0

    temperatures = [
        c for c in params["numeric_features"] if c.startswith(("ts_", "ta_"))
    ]
    for c in temperatures:
        v = F.col(c).cast("double")
        val = val.withColumn(c, F.when(
            F.isnan(v) | (F.abs(v) == float("inf")), F.lit(None)
        ).otherwise(v))

    scored = forest.transform(preprocessing.transform(val)).withColumn(
        "pred", F.col("prediction") + F.col("sm_mean_lag1")
    ).cache()
    metrics = scored.agg(
        F.count("*").alias("n"),
        F.avg(F.abs(F.col("pred") - F.col("sm_mean"))).alias("mae")
    ).first()
    assert metrics.n == params["validation_rows"]
    assert math.isclose(metrics.mae, params["validation_mae"],
                        rel_tol=1e-10, abs_tol=1e-12)

    keys = ["network", "station", "date", "season", "climate_kg",
            "station_group", "time_group", "sm_mean"]
    rf = scored.select(*keys, "pred").withColumn("model", F.lit("rf"))
    persistence = scored.select(
        *keys, F.col("sm_mean_lag1").alias("pred")
    ).withColumn("model", F.lit("persistence"))
    predictions = (rf.unionByName(persistence)
                   .withColumn("cell", F.lit("val"))
                   .withColumn("horizon", F.lit(args.horizon)))
    destination = run / "validation_predictions"
    predictions.write.mode("errorifexists").partitionBy("model").parquet(
        destination.as_uri()
    )
    saved = spark.read.parquet(destination.as_uri())
    assert saved.count() == 2 * metrics.n
    assert saved.groupBy("network", "station", "date", "model").count().filter(
        "count > 1"
    ).limit(1).count() == 0
    print(f"PASS: reloaded RF reproduces n={metrics.n}, MAE={metrics.mae}")
    print("Saved:", destination)
finally:
    spark.stop()
