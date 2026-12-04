"""Step 2: the four baselines (persistence, climatology, linear, Huber) and their scores.

Needs to exist already:
    DATA/features_h<H>/    from preprocess.py

    spark-submit pipeline/jobs/baseline.py DATA RESULTS [--horizons 1 3 7] [--refit-on-val]

Writes:
    DATA/baseline_predictions_h<H>/   one row per station-day and model (scripts/evaluate.py reads this)
    RESULTS/val_metrics.csv           MAE, RMSE, R2 on validation
    RESULTS/grids.csv                 every linear and Huber setting tried
    RESULTS/test_metrics.csv          MAE and skill with 95% intervals, per horizon and group
    RESULTS/by_season.csv, by_climate.csv, by_network.csv, by_station.csv
    RESULTS/hypotheses.txt, baseline_run.json

--refit-on-val: fit the chosen setting again on training + validation rows and use that
model for the test groups. Validation scores still come from the training-only model.
random_forest.py does the same.

Same models and scoring as the team's scripts/baselines.py and scripts/evaluate.py.
"""
import argparse
import math
from pathlib import Path

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F

from common import RunLog, start_spark, stop_if_missing, stop_if_present, write_csv

STATION = ["network", "station"]
TARGET = "sm_mean"
LINEAR_INPUTS = ["sm_mean_lag1", "sm_mean_lag3_fill", "sm_mean_lag7_fill",
                 "doy_sin", "doy_cos", "latitude", "longitude", "elevation"]
CLIMATOLOGY_HALF_WIDTH = 7          # average over 7 days either side of the day of year
LINEAR_SETTINGS = [dict(regParam=reg, elasticNetParam=mix, maxIter=100)
                   for reg, mix in [(0.0, 0.0), (1e-4, 0.0), (1e-4, 0.5), (1e-3, 0.0), (1e-3, 0.5)]]
HUBER_SETTINGS = [dict(loss="huber", regParam=reg, epsilon=epsilon, maxIter=200)
                  for reg, epsilon in [(0.0, 1.35), (1e-4, 1.35), (1e-3, 1.35), (0.0, 1.1)]]
MODELS = ["persistence", "climatology", "linear", "huber"]
ROW_LABELS = ["network", "station", "date", "season", "climate_kg", "station_group", "time_group", TARGET]

REFERENCE_MODEL = "persistence"     # skill is measured against this
HEADLINE_MODEL = "huber"            # hypotheses.txt reports this one
BOOTSTRAP_RESAMPLES, SEED = 2000, 435


# ------------------------------------------------------------ predictions

def evaluation_group():
    station, time = F.col("station_group"), F.col("time_group")
    return (F.when((station == "val") & (time == "train"), "val")
            .when((station == "train") & (time == "test"), "T1_future")          # known stations, 2026
            .when((station == "test") & (time == "train"), "T2_new_stations")    # new stations, before 2026
            .when((station == "test") & (time == "test"), "T3_both"))            # new stations, 2026


def fit_linear_model(rows, settings):
    """Scale the inputs to mean 0 and spread 1, then fit the regression, all from `rows`."""
    return Pipeline(stages=[
        VectorAssembler(inputCols=LINEAR_INPUTS, outputCol="raw"),
        StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
        LinearRegression(featuresCol="features", labelCol=TARGET, predictionCol="pred", **settings),
    ]).fit(rows)


def choose_best_settings(model_name, settings_to_try, train, validation, horizon, grid_log):
    """Fit each setting on the training rows; keep the one with the lowest validation MAE."""
    best = None
    for settings in settings_to_try:
        model = fit_linear_model(train, settings)
        error = F.abs(F.col("pred") - F.col(TARGET))
        validation_mae = model.transform(validation).agg(F.avg(error)).first()[0]
        grid_log.append([horizon, model_name, settings["regParam"],
                         settings.get("elasticNetParam", ""), settings.get("epsilon", ""),
                         f"{validation_mae:.5f}", model.stages[-1].summary.totalIterations, 0])
        if best is None or validation_mae < best["mae"]:
            best = dict(mae=validation_mae, model=model, settings=settings, log_row=len(grid_log) - 1)
    grid_log[best["log_row"]][-1] = 1               # the "chosen" column
    return best["model"], best["settings"]


def add_climatology(rows, train):
    """The usual moisture for that time of year, from training rows: the station's own
    average if it has one, else its climate class's, else everyone's, else the plain
    training average."""
    nearby_days = F.sequence(F.lit(-CLIMATOLOGY_HALF_WIDTH), F.lit(CLIMATOLOGY_HALF_WIDTH))
    # Each training row counts toward the 15 days of year around it.
    spread = (train.select(*STATION, "climate_kg", "day_of_year", TARGET)
              .withColumn("offset", F.explode(nearby_days))
              .withColumn("day_of_year", F.pmod(F.col("day_of_year") - 1 + F.col("offset"), F.lit(366)) + 1))
    station_average = spread.groupBy(*STATION, "day_of_year").agg(F.avg(TARGET).alias("station_average"))
    class_average = spread.groupBy("climate_kg", "day_of_year").agg(F.avg(TARGET).alias("class_average"))
    overall_average = spread.groupBy("day_of_year").agg(F.avg(TARGET).alias("overall_average"))
    # Last resort, for a time of year with no training rows at all: early January in
    # Colorado is frozen in every training winter.
    training_average = F.lit(train.agg(F.avg(TARGET)).first()[0])
    return (rows
            .join(station_average, [*STATION, "day_of_year"], "left")
            .join(F.broadcast(class_average), ["climate_kg", "day_of_year"], "left")    # small
            .join(F.broadcast(overall_average), ["day_of_year"], "left")                # 366 rows
            .withColumn("climatology", F.coalesce("station_average", "class_average",
                                                  "overall_average", training_average)))


def predict_all_models(features, horizon, grid_log, refit_on_val):
    """One row per scored station-day, one prediction column per model.

    Only days every model can predict are kept (filled lags present, no empty linear input),
    so the four models are compared on the same days.
    """
    usable = (features
              .filter(F.col("fill_ok"))
              .dropna(subset=LINEAR_INPUTS + [TARGET])
              .select(*ROW_LABELS, *LINEAR_INPUTS,
                      F.dayofyear("date").alias("day_of_year"),
                      evaluation_group().alias("group")))
    train = usable.filter((F.col("station_group") == "train") & (F.col("time_group") == "train")).cache()
    scored = usable.filter(F.col("group").isNotNull()).cache()
    validation = scored.filter(F.col("group") == "val").cache()
    train_and_validation = train.unionByName(validation).cache() if refit_on_val else None

    predictions = scored.withColumn("persistence", F.col("sm_mean_lag1"))
    predictions = add_climatology(predictions, train)

    for model_name, settings_to_try in (("linear", LINEAR_SETTINGS), ("huber", HUBER_SETTINGS)):
        model, settings = choose_best_settings(model_name, settings_to_try, train, validation,
                                               horizon, grid_log)
        predictions = (model.transform(predictions)
                       .withColumnRenamed("pred", model_name).drop("raw", "features"))
        if refit_on_val:
            # Validation days keep the training-only prediction: a model must not be scored
            # on days it learned from. The test groups take the refit model's.
            refit_model = fit_linear_model(train_and_validation, settings)
            from_refit_unless_validation = (F.when(F.col("group") == "val", F.col(model_name))
                                            .otherwise(F.col("pred")))
            predictions = (refit_model.transform(predictions)
                           .withColumn(model_name, from_refit_unless_validation)
                           .drop("pred", "raw", "features"))

    predictions = predictions.select(*ROW_LABELS, "group", *MODELS).cache()
    training_rows = train.count()
    predictions.count()                             # fill the cache before its inputs are released
    for table in (train, scored, validation, train_and_validation):
        if table is not None:
            table.unpersist()
    return predictions, training_rows


# ------------------------------------------------------------ scoring

def collect_error_sums(predictions, horizon):
    """Five sums per group, station and season, for every model, in one pass over the data:
    rows, sum |error|, sum error^2, sum truth, sum truth^2.

    Every score below is computed from these, so the cluster's part ends here with a few
    thousand rows; the rest is ordinary Python.
    """
    truth = F.col(TARGET)
    sums = [F.count("*").alias("rows"), F.sum(truth).alias("truth"), F.sum(truth * truth).alias("truth_squared")]
    for model in MODELS:
        error = F.col(model) - truth
        sums += [F.sum(F.abs(error)).alias(f"abs_error_{model}"),
                 F.sum(error * error).alias(f"squared_error_{model}"),
                 F.sum((F.col(model).isNull() | F.isnan(model)).cast("int")).alias(f"missing_{model}")]

    records = []
    for row in predictions.groupBy("group", *STATION, "climate_kg", "season").agg(*sums).collect():
        for model in MODELS:
            if row[f"missing_{model}"]:
                raise ValueError(f"{model} has missing predictions at horizon {horizon}")
            records.append(dict(
                horizon=horizon, group=row["group"], network=row["network"], station=row["station"],
                climate_kg=row["climate_kg"], season=row["season"], model=model,
                sums=np.array([row["rows"], row[f"abs_error_{model}"], row[f"squared_error_{model}"],
                               row["truth"], row["truth_squared"]], dtype=float)))
    return records


def scores_from_sums(sums):
    """(MAE, RMSE, R2) from one set of five sums, or from many at once (one per row).

    MAE = sum|error| / rows       RMSE = sqrt(sum error^2 / rows)
    R2  = 1 - sum error^2 / (sum truth^2 - (sum truth)^2 / rows)
    """
    rows, abs_error, squared_error, truth, truth_squared = sums.T
    spread_of_truth = truth_squared - truth * truth / rows
    with np.errstate(divide="ignore", invalid="ignore"):
        r2 = np.where(spread_of_truth > 0, 1 - squared_error / spread_of_truth, np.nan)
        return abs_error / rows, np.sqrt(squared_error / rows), r2


def add_up(records, split_by):
    """Total the sums for each (horizon, group, *split_by, model)."""
    totals = {}
    for record in records:
        key = (record["horizon"], record["group"], *(record[c] for c in split_by), record["model"])
        totals[key] = totals.get(key, 0) + record["sums"]
    return totals


def rounded(number, digits=5):
    return "" if number is None or math.isnan(number) else f"{float(number):.{digits}f}"


def write_validation_table(records, path):
    validation_only = [record for record in records if record["group"] == "val"]
    table = []
    for (horizon, _, model), sums in add_up(validation_only, []).items():
        mae, rmse, r2 = (float(score) for score in scores_from_sums(sums))
        table.append([horizon, model, int(sums[0]), rounded(mae), rounded(rmse), rounded(r2, 4)])
    write_csv(path, ["horizon", "model", "n", "mae", "rmse", "r2"], table)


def write_breakdown(records, split_by, path):
    """Scores per horizon, group and `split_by` (season, climate class, network or station)."""
    totals = add_up(records, split_by)
    scores = {key: [float(score) for score in scores_from_sums(sums)] for key, sums in totals.items()}

    def horizon_group_split_then_best_first(key):
        return key[0], key[1], [str(part or "") for part in key[2:-1]], scores[key][0]

    table = []
    for key in sorted(totals, key=horizon_group_split_then_best_first):
        mae, rmse, r2 = scores[key]
        reference = scores.get((*key[:-1], REFERENCE_MODEL))
        skill = 1 - mae / reference[0] if reference and reference[0] else float("nan")
        table.append([*key, int(totals[key][0]), rounded(mae), rounded(rmse), rounded(r2, 4), rounded(skill, 4)])
    write_csv(path, ["horizon", "cell", *split_by, "model", "n", "mae", "rmse", "r2", "skill_vs_persistence"], table)


def write_test_table(records, results):
    """MAE and skill with 95% intervals.

    Days from one station resemble each other, so they are not independent evidence:
    whole STATIONS are resampled (with replacement) 2000 times and the middle 95% kept.
    Every model is scored on the same resamples, so the skill interval compares like with
    like. Same seed and draw order as scripts/evaluate.py.
    """
    per_station = add_up(records, STATION)
    random = np.random.default_rng(SEED)
    table, verdicts = [], []
    for horizon, group in sorted({key[:2] for key in per_station}):
        stations = sorted({key[2:4] for key in per_station if key[:2] == (horizon, group)})
        station_sums = {model: np.array([per_station.get((horizon, group, *station, model), np.zeros(5))
                                         for station in stations])
                        for model in MODELS}
        draws = random.integers(0, len(stations), size=(BOOTSTRAP_RESAMPLES, len(stations)))
        times_drawn = np.stack([np.bincount(draw, minlength=len(stations)) for draw in draws])

        reference_mae = scores_from_sums(station_sums[REFERENCE_MODEL].sum(axis=0))[0]
        reference_resampled = scores_from_sums(times_drawn @ station_sums[REFERENCE_MODEL])[0]
        for model in sorted(MODELS):
            mae, rmse, r2 = (float(score) for score in scores_from_sums(station_sums[model].sum(axis=0)))
            mae_resampled = scores_from_sums(times_drawn @ station_sums[model])[0]
            mae_low, mae_high = np.percentile(mae_resampled, [2.5, 97.5])
            skill = 1 - mae / reference_mae
            skill_low, skill_high = np.percentile(1 - mae_resampled / reference_resampled, [2.5, 97.5])
            table.append([horizon, group, model, len(stations), int(station_sums[model][:, 0].sum()),
                          rounded(mae), rounded(mae_low), rounded(mae_high), rounded(rmse), rounded(r2, 4),
                          rounded(skill, 4), rounded(skill_low, 4), rounded(skill_high, 4)])
            if model == HEADLINE_MODEL and group != "val":
                if skill_low > 0:
                    verdict = "SUPPORTED"
                elif skill_high < 0:
                    verdict = "REJECTED (worse)"
                else:
                    verdict = "NOT SUPPORTED (no clear difference)"
                verdicts.append(f"  {horizon}-day, {group}: skill {skill:.3f} "
                                f"[{skill_low:.3f}, {skill_high:.3f}] -> {verdict}")

    write_csv(f"{results}/test_metrics.csv",
              ["horizon", "cell", "model", "stations", "n", "mae", "mae_ci_lo", "mae_ci_hi", "rmse", "r2",
               "skill_vs_persistence", "skill_ci_lo", "skill_ci_hi"], table)
    question = (f"RQ1: does {HEADLINE_MODEL} beat persistence (lower MAE)? "
                "Supported if the skill interval is above 0.")
    Path(f"{results}/hypotheses.txt").write_text("\n".join([question, *verdicts]) + "\n")
    print("\n".join([question, *verdicts]))


# ------------------------------------------------------------ main

def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("data")
    parser.add_argument("results")
    parser.add_argument("--horizons", type=int, nargs="+", default=[1, 3, 7], choices=(1, 3, 7))
    parser.add_argument("--refit-on-val", action="store_true")
    args = parser.parse_args()
    data = args.data.rstrip("/")

    spark = start_spark("ismn-baseline")
    stop_if_missing(spark, [f"{data}/features_h{h}" for h in args.horizons])
    stop_if_present(spark, [f"{data}/baseline_predictions_h{h}" for h in args.horizons])
    log = RunLog(spark, vars(args))

    records, grid_log = [], []
    for horizon in args.horizons:
        features = spark.read.parquet(f"{data}/features_h{horizon}")
        predictions, training_rows = predict_all_models(features, horizon, grid_log, args.refit_on_val)
        log.step(f"models h{horizon}", training_rows=training_rows)

        records += collect_error_sums(predictions, horizon)
        # scripts/evaluate.py wants one row per model, and calls the group "cell".
        (predictions.withColumnRenamed("group", "cell")
         .unpivot(ROW_LABELS + ["cell"], MODELS, "model", "pred")
         .withColumn("horizon", F.lit(horizon))
         .write.mode("errorifexists").partitionBy("model")
         .parquet(f"{data}/baseline_predictions_h{horizon}"))
        log.step(f"scores h{horizon}")
        predictions.unpersist()
    spark.stop()

    results = args.results.rstrip("/")
    write_validation_table(records, f"{results}/val_metrics.csv")
    write_csv(f"{results}/grids.csv",
              ["horizon", "model", "regParam", "elasticNetParam", "epsilon", "val_mae", "iterations", "chosen"],
              grid_log)
    write_breakdown(records, ["season"], f"{results}/by_season.csv")
    write_breakdown(records, ["climate_kg"], f"{results}/by_climate.csv")
    write_breakdown(records, ["network"], f"{results}/by_network.csv")
    write_breakdown(records, STATION, f"{results}/by_station.csv")
    write_test_table(records, results)
    log.step("tables")
    log.save(f"{results}/baseline_run.json")


if __name__ == "__main__":
    main()
