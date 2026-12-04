"""LOCAL COPY of scripts/baselines.py with one addition: --refit-on-val.
It also gives climatology one more fallback (search for ADDED). Everything else is the
team's script unchanged. Made for pipeline/run.sh; if the option
goes into scripts/baselines.py, delete this file and point the launcher back at that one.

Issue #9: four simple baselines, scored on validation, with predictions saved for #11.

Reads the features table from jobs/build_features.py (Lena, #6): Parquet partitioned by
station_group (train / val / test) and time_group (train / test).

  persistence : tomorrow = the newest known day (sm_mean_lag1). No training.
  climatology : the average moisture for that time of year (+-7 days), from training rows.
                A training station uses its own average; a new station uses the average of
                its climate class (Koppen letter), since it has no history of its own.
  linear      : Spark MLlib LinearRegression on standardized features. A small grid of
                regularization settings is tried; the one with the lowest validation MAE wins.
  huber       : the same linear model fitted with Huber loss instead of squared error:
                    r^2 / 2                               if |r| <= epsilon * s
                    epsilon * s * (|r| - epsilon * s / 2) otherwise
                r = the miss on one row, s = a scale Spark fits along with the model.
                Small misses count squared, large ones only in proportion, so the rare big
                jump (rain, snowmelt) pulls the line less and it follows the ordinary day.
                That is closer to what MAE scores. A small grid is tried, picked the same way.

All four are scored on the SAME rows (fill_ok, every linear input present), so the
comparison is fair.

--refit-on-val (off by default): once each grid has picked its setting on validation, fit
that setting again on training + validation rows and use THAT model for the three test
groups. This matches scripts/finalize_rf.py, which refits the forest the same way, so
neither model sees more data than the other. Validation predictions and val_metrics.csv
still come from the training-only model: a model must not be scored on rows it learned from.
Climatology is not refit; it stays a training-rows average.

Run on albany from the repo folder:
    python scripts/baselines.py FEATURES_DIR results/h1 --horizon 1
On a cluster the CSVs must go to a normal folder and the predictions to HDFS:
    spark-submit scripts/baselines.py FEATURES_DIR results/h1 --horizon 1 \
        --predictions-dir hdfs:///.../baselines_predictions_h1
Writes:
    results/h1/val_metrics.csv     one row per model: n, MAE, RMSE, R2 on validation
    results/h1/linear_grid.csv     validation MAE for every linear setting tried
    results/h1/huber_grid.csv      the same for Huber, with the iterations each fit took
    results/h1/predictions/        every model's prediction for val and test rows (#11 reads this);
                                   --predictions-dir puts it somewhere else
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
# (regParam, epsilon). Spark's Huber takes L2 regularization only, so there is no elasticNet.
# epsilon must stay above 1; 1.35 is Spark's default, smaller leans further toward absolute error.
HUBER_GRID = [(0.0, 1.35), (1e-4, 1.35), (1e-3, 1.35), (0.0, 1.1)]
LINEAR_MAX_ITER = 100
HUBER_MAX_ITER = 200                             # no closed form: L-BFGS, one pass over train per step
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


def fit(rows, params):
    """Assemble features -> standardize them -> regression, all learned from `rows`."""
    return Pipeline(stages=[
        VectorAssembler(inputCols=LINEAR_FEATURES, outputCol="raw"),
        StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
        LinearRegression(featuresCol="features", labelCol=TARGET, predictionCol="pred", **params)]).fit(rows)


def fit_best(name, train, val, settings):
    """Fit one model per setting; keep the one with the lowest MAE on validation.

    settings : list of dicts of LinearRegression parameters (regParam, loss, ...).
    Every fit is assemble features -> standardize them -> regression, with the scaling
    learned from the training rows only.
    Returns (best fitted pipeline, its setting, one (setting, val MAE, iterations) per fit).
    """
    tried, best = [], None
    for params in settings:
        model = fit(train, params)
        mae = (model.transform(val)
               .agg(F.avg(F.abs(F.col("pred") - F.col(TARGET)))).first()[0])
        iterations = model.stages[-1].summary.totalIterations
        tried.append((params, mae, iterations))
        shown = " ".join(f"{k}={v}" for k, v in params.items() if k not in ("loss", "maxIter"))
        print(f"  {name} {shown}: val MAE {mae:.5f}  ({iterations} iterations)")
        if best is None or mae < best[0]:
            best = (mae, model, params)
    return best[1], best[2], tried


def write_grid(path, columns, tried, chosen):
    """One row per setting tried. `columns` are the parameter names to show."""
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow([*columns, "val_mae", "iterations", "chosen"])
        for params, mae, iterations in tried:
            w.writerow([*(params[c] for c in columns), f"{mae:.5f}", iterations, int(params == chosen)])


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
    ap.add_argument("--predictions-dir", default=None,
                    help="NEW folder for the predictions Parquet (default: OUT_DIR/predictions)")
    ap.add_argument("--refit-on-val", action="store_true",
                    help="Predict the test groups with the chosen settings refit on train + validation rows")
    args = ap.parse_args()
    predictions_dir = args.predictions_dir or f"{args.out_dir}/predictions"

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
                   # ADDED: when no training row falls near that day of year at all (Colorado,
                   # 1-3 January: frozen in every training winter), use the training average.
                   .withColumn("pred", F.coalesce("clim_station", "clim_class", "clim_all",
                                                  F.lit(train.agg(F.avg(TARGET)).first()[0])))
                   .withColumn("model", F.lit("climatology")))

    # 4. Linear regression, squared error then Huber loss. Same features and scaling;
    #    each tries its grid and keeps the setting with the lowest MAE on validation.
    val = evalrows.filter(F.col("cell") == "val").cache()
    linear_model, linear_best, linear_tried = fit_best("linear", train, val, [
        dict(regParam=reg, elasticNetParam=enet, maxIter=LINEAR_MAX_ITER) for reg, enet in GRID])
    huber_model, huber_best, huber_tried = fit_best("huber", train, val, [
        dict(loss="huber", regParam=reg, epsilon=eps, maxIter=HUBER_MAX_ITER) for reg, eps in HUBER_GRID])
    if args.refit_on_val:
        # Validation rows keep the training-only model; the test groups get the refit one.
        both = train.unionByName(val).cache()
        test = evalrows.filter(F.col("cell") != "val")
        print(f"refit on train + validation: {both.count()} rows")
        linear = linear_model.transform(val).unionByName(fit(both, linear_best).transform(test))
        huber = huber_model.transform(val).unionByName(fit(both, huber_best).transform(test))
    else:
        linear, huber = linear_model.transform(evalrows), huber_model.transform(evalrows)
    linear = linear.withColumn("model", F.lit("linear"))
    huber = huber.withColumn("model", F.lit("huber"))

    # 5. Put all predictions in one table, same columns, and save it for #11.
    cols = KEEP + ["cell", "model", "pred"]
    preds = (persistence.select(*cols).unionByName(climatology.select(*cols))
             .unionByName(linear.select(*cols)).unionByName(huber.select(*cols))
             .withColumn("horizon", F.lit(args.horizon)))
    preds.write.mode("errorifexists").partitionBy("model").parquet(predictions_dir)

    # 6. Validation table for the report.
    saved = spark.read.parquet(predictions_dir)
    os.makedirs(args.out_dir, exist_ok=True)
    with open(f"{args.out_dir}/val_metrics.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["horizon", "model", "n", "mae", "rmse", "r2"])
        for name, n, mae, rmse, r2 in sorted(scores(saved.filter(F.col("cell") == "val")), key=lambda r: r[2]):
            w.writerow([args.horizon, name, n, f"{mae:.5f}", f"{rmse:.5f}", f"{r2:.4f}"])
            print(f"{name:<12} n={n:<8} MAE={mae:.5f} RMSE={rmse:.5f} R2={r2:.4f}")
    write_grid(f"{args.out_dir}/linear_grid.csv", ["regParam", "elasticNetParam"], linear_tried, linear_best)
    write_grid(f"{args.out_dir}/huber_grid.csv", ["regParam", "epsilon"], huber_tried, huber_best)
    spark.stop()


if __name__ == "__main__":
    main()
