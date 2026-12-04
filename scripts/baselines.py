"""Issue #9: three simple baselines, scored on validation, with predictions saved for #11.

Reads the features table from jobs/build_features.py (Lena, #6): Parquet partitioned by
station_group (train / val / test) and time_group (train / test).

  persistence : tomorrow = the newest known day (sm_mean_lag1). No training.
  climatology : the average moisture for that time of year (+-7 days), from training rows.
                A training station uses its own average; a new station uses the average of
                its climate class (Koppen letter), since it has no history of its own.
  linear      : Spark MLlib LinearRegression on standardized features. A small grid of
                regularization settings is tried; the one with the lowest validation MAE wins.

All three are scored on the SAME rows (fill_ok, every linear input present), so the
comparison is fair.

Run on albany from the repo folder:
    python scripts/baselines.py FEATURES_DIR results/h1 --horizon 1
Writes:
    results/h1/val_metrics.csv     one row per model: n, MAE, RMSE, R2 on validation
    results/h1/linear_grid.csv     validation MAE for every linear setting tried
    results/h1/predictions/        every model's prediction for val and test rows (#11 reads this)
"""
import argparse
import csv
import os

from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession, functions as F

TARGET = "sm_mean"
LINEAR_FEATURES = ["sm_mean_lag1", "sm_mean_lag3_fill", "sm_mean_lag7_fill",
                   "doy_sin", "doy_cos", "latitude", "longitude", "elevation"]
WINDOW_DAYS = 7                                  # climatology averages +-7 days of the year
GRID = [(0.0, 0.0), (1e-4, 0.0), (1e-4, 0.5), (1e-3, 0.0), (1e-3, 0.5)]   # (regParam, elasticNet)
KEEP = ["network", "station", "date", "season", "climate_kg",
        "station_group", "time_group", TARGET]


def cell_of():
    """Name each evaluation group. Val = new stations, before 2026.
    Test has three cells: T1 known stations in 2026, T2 new stations before 2026, T3 both new."""
    sg, tg = F.col("station_group"), F.col("time_group")
    return (F.when((sg == "val") & (tg == "train"), "val")
             .when((sg == "train") & (tg == "test"), "T1_future")
             .when((sg == "test") & (tg == "train"), "T2_new_stations")
             .when((sg == "test") & (tg == "test"), "T3_both")
             .otherwise(None))


def scores(pred_df):
    """MAE, RMSE, R2 for each model, in one Spark aggregation."""
    err = F.col("pred") - F.col(TARGET)
    rows = (pred_df.groupBy("model")
            .agg(F.count("*").alias("n"),
                 F.avg(F.abs(err)).alias("mae"),
                 F.sqrt(F.avg(err * err)).alias("rmse"),
                 F.sum(err * err).alias("sse"),
                 F.variance(TARGET).alias("var_y"))
            .collect())
    return [(r.model, r.n, r.mae, r.rmse, 1 - r.sse / (r.var_y * (r.n - 1))) for r in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("features_dir")
    ap.add_argument("out_dir")
    ap.add_argument("--horizon", type=int, default=1, help="1, 3 or 7: only used as a label")
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"baselines-h{args.horizon}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # 1. Load. Keep rows where every model can predict, so all are scored on the same rows.
    data = spark.read.parquet(args.features_dir).filter(F.col("fill_ok"))
    for c in LINEAR_FEATURES + [TARGET]:
        data = data.filter(F.col(c).isNotNull())
    data = data.withColumn("doy", F.dayofyear("date")).withColumn("cell", cell_of())
    train = data.filter((F.col("station_group") == "train") & (F.col("time_group") == "train")).cache()
    evalrows = data.filter(F.col("cell").isNotNull()).cache()
    print("training rows:", train.count(), " evaluation rows:", evalrows.count())

    # 2. Persistence: copy the newest known day.
    persistence = evalrows.withColumn("pred", F.col("sm_mean_lag1")).withColumn("model", F.lit("persistence"))

    # 3. Climatology. Each training row counts toward the 15 days of year around it,
    #    then we average. Done per station and per climate class.
    offsets = F.explode(F.sequence(F.lit(-WINDOW_DAYS), F.lit(WINDOW_DAYS)))
    spread = (train.select("network", "station", "climate_kg", "doy", TARGET)
              .withColumn("off", offsets)
              .withColumn("doy", F.pmod(F.col("doy") - 1 + F.col("off"), F.lit(366)) + 1))
    by_station = spread.groupBy("network", "station", "doy").agg(F.avg(TARGET).alias("clim_station"))
    by_climate = spread.groupBy("climate_kg", "doy").agg(F.avg(TARGET).alias("clim_class"))
    by_all = spread.groupBy("doy").agg(F.avg(TARGET).alias("clim_all"))   # last resort
    climatology = (evalrows
                   .join(by_station, ["network", "station", "doy"], "left")
                   .join(by_climate, ["climate_kg", "doy"], "left")
                   .join(by_all, ["doy"], "left")
                   .withColumn("pred", F.coalesce("clim_station", "clim_class", "clim_all"))
                   .withColumn("model", F.lit("climatology")))

    # 4. Linear regression: assemble features -> scale them -> fit. Try each setting,
    #    keep the one with the lowest MAE on validation.
    val = evalrows.filter(F.col("cell") == "val")
    grid_rows, best = [], None
    for reg, enet in GRID:
        pipe = Pipeline(stages=[
            VectorAssembler(inputCols=LINEAR_FEATURES, outputCol="raw"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
            LinearRegression(featuresCol="features", labelCol=TARGET, predictionCol="pred",
                             regParam=reg, elasticNetParam=enet, maxIter=100)])
        model = pipe.fit(train)
        mae = (model.transform(val)
               .agg(F.avg(F.abs(F.col("pred") - F.col(TARGET)))).first()[0])
        grid_rows.append((reg, enet, mae))
        print(f"  linear regParam={reg} elasticNet={enet}: val MAE {mae:.5f}")
        if best is None or mae < best[0]:
            best = (mae, model, reg, enet)
    linear = best[1].transform(evalrows).withColumn("model", F.lit("linear"))

    # 5. Put all predictions in one table, same columns, and save it for #11.
    cols = KEEP + ["cell", "model", "pred"]
    preds = (persistence.select(*cols).unionByName(climatology.select(*cols))
             .unionByName(linear.select(*cols))
             .withColumn("horizon", F.lit(args.horizon)))
    preds.write.mode("errorifexists").partitionBy("model").parquet(f"{args.out_dir}/predictions")

    # 6. Validation table for the report.
    saved = spark.read.parquet(f"{args.out_dir}/predictions")
    os.makedirs(args.out_dir, exist_ok=True)
    with open(f"{args.out_dir}/val_metrics.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["horizon", "model", "n", "mae", "rmse", "r2"])
        for name, n, mae, rmse, r2 in sorted(scores(saved.filter(F.col("cell") == "val")), key=lambda r: r[2]):
            w.writerow([args.horizon, name, n, f"{mae:.5f}", f"{rmse:.5f}", f"{r2:.4f}"])
            print(f"{name:<12} n={n:<8} MAE={mae:.5f} RMSE={rmse:.5f} R2={r2:.4f}")
    with open(f"{args.out_dir}/linear_grid.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["regParam", "elasticNetParam", "val_mae", "chosen"])
        for reg, enet, mae in grid_rows:
            w.writerow([reg, enet, f"{mae:.5f}", int((reg, enet) == best[2:])])
    spark.stop()


if __name__ == "__main__":
    main()
