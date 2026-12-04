"""Export the selected h1 strict delta RF and matched persistence predictions."""
import json
import math
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.regression import RandomForestRegressionModel
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("Export RF validation")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
try:
    run = Path.home() / "cs435-rf/h1-strict-delta-grid-20261204T043747Z"
    root = (Path.home() / "cs435-data/task6-h1-review/features_h1").as_uri()
    params = json.loads((run / "params.json").read_text())
    assert params["target"] == "delta"
    preprocessing = PipelineModel.load((run / "preprocessing").as_uri())
    forest = RandomForestRegressionModel.load((run / "best_forest").as_uri())

    val = (spark.read.option("basePath", root)
           .parquet(root + "/station_group=val/time_group=train")
           .filter(F.col("strict_ok")))
    assert val.filter(
        F.col("date").isNull()
        | (F.col("date") >= F.lit("2025-12-25").cast("date"))
    ).limit(1).count() == 0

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
                   .withColumn("horizon", F.lit(1)))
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
