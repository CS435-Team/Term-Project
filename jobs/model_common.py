"""Shared by the training jobs (train_linear.py now, the forest job later).

What every model run has in common: which rows are train / val / test, which
columns are features, the persistence baseline, and how a prediction is scored.
Keeping it here means the linear model and the forest are scored on the same
rows with the same metrics.

Imported as a plain module: spark-submit puts the script's own folder (jobs/)
on the path. Only the driver needs it; nothing here runs inside a UDF.

Rows used
---------
train : station_group = train, time_group = train
val   : station_group = val,   time_group = train
The three test sets of splits/README.md are only read with --final.
A variant picks the rows and the soil moisture lags:
    drop : strict_ok rows, exact lags 1, 3, 7
    fill : fill_ok rows, filled lags 3 and 7 with their age

Baselines that need no training
-------------------------------
persistence : the newest known value, PERSISTENCE_COLUMN.
climatology : the usual value for the row's climate class on that day of the
              year, from the training rows. See fit_climatology().

Metrics
-------
    MAE   = mean(|y - yhat|)
    RMSE  = sqrt(mean((y - yhat)^2))
    bias  = mean(yhat - y)             above 0 = predicts too wet
    p90   = 90th percentile of |y - yhat|   (approximate)
    R2    = 1 - mean((y - yhat)^2) / variance of y in the same rows
            (on the soil moisture level, so it is high for every model:
            most of the variance is between stations and seasons)
    skill = 1 - MAE / MAE of persistence on the same rows
    rmse_skill = the same with RMSE
reported overall and for every grouping in group_columns().
"""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TARGET = "sm_mean"
PERSISTENCE_COLUMN = "sm_mean_lag1"
LABEL = "delta"                     # what the models fit: TARGET - PERSISTENCE_COLUMN

# variant -> which rows it trains and scores on, and which soil moisture lags it sees.
VARIANTS = {
    "drop": {"rows": "strict_ok",
             "lags": ["sm_mean_lag1", "sm_mean_lag3", "sm_mean_lag7"]},
    "fill": {"rows": "fill_ok",
             "lags": ["sm_mean_lag1", "sm_mean_lag3_fill", "sm_mean_lag7_fill",
                      "sm_mean_lag3_age", "sm_mean_lag7_age"]},
}
WEATHER_FEATURES = [
    "ts_mean_lag1", "ts_mean_lag3", "ts_mean_lag7",
    "ta_mean_lag1", "ta_mean_lag3", "ta_mean_lag7",
    "p_sum_1d", "p_sum_3d", "p_sum_7d", "has_precip",
    "sd_mean_lag1", "sweq_mean_lag1", "has_snow",
]
CALENDAR_FEATURES = ["doy_sin", "doy_cos"]
ATTRIBUTE_FEATURES = ["latitude", "longitude", "elevation",
                      "clay_fraction", "sand_fraction", "silt_fraction"]
CATEGORICAL_FEATURES = ["climate_kg", "landcover"]   # forest only; the linear model skips them
# Can be null in the features table. Filled with the TRAINING median (splits/README.md rule 1).
IMPUTED_FEATURES = [c for c in WEATHER_FEATURES if c.startswith(("ts_", "ta_"))] + ATTRIBUTE_FEATURES
# Metrics are broken down by these. station_id, change and max_age are added in load_set().
GROUP_BY = ["season", "month", "year", "network", "climate_kg", "station_id", "change"]
FILL_GROUP_BY = ["strict_ok", "max_age"]         # extra breakdowns for the fill variant
CHANGE_STEP = 0.005                              # m3/m3: a smaller daily change counts as steady

# name -> (station_group, time_group), from splits/README.md.
TRAIN_SET = ("train", "train")
VAL_SET = {"val": ("val", "train")}
TEST_SETS = {"test_new_places": ("test", "train"),
             "test_future_dates": ("train", "test"),
             "test_new_places_future": ("test", "test")}

SEED = 435
METRIC_COLUMNS = ["model", "set", "group_by", "group", "n", "mae", "rmse", "r2", "bias",
                  "p90_abs_error", "skill", "rmse_skill"]
PRINTED_BREAKDOWNS = ("season", "change", "network", "climate_kg")   # on screen; all are in metrics.csv
CLASS_COLUMN = "climate_kg"         # the climate class: climatology and per-class models group by it
CLIMATOLOGY_WINDOW_DAYS = 7         # each day of year averages the days within this many of it
DAYS_IN_YEAR = 366                  # dayofyear() runs 1..366
PREDICTION_COLUMNS = ["network", "station", "date", "season", "station_group", "time_group",
                      "strict_ok", TARGET, PERSISTENCE_COLUMN, "prediction"]


def build_spark(app_name: str = "ismn-train") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")      # keep Spark's progress chatter off the screen
    return spark


def numeric_features(variant: str, attributes: bool = True) -> list[str]:
    """The numeric feature list for a variant, with or without station attributes."""
    features = VARIANTS[variant]["lags"] + WEATHER_FEATURES + CALENDAR_FEATURES
    return features + ATTRIBUTE_FEATURES if attributes else features


def load_set(spark: SparkSession, features_dir: str, groups: tuple[str, str],
             variant: str, partitions: int | None = None) -> DataFrame:
    """Read one (station_group, time_group) set, keep the variant's rows, add LABEL.

    - Filtering on the two partition columns skips the other folders.
    - LABEL = TARGET - PERSISTENCE_COLUMN: the change since the newest known day.
    - Flag and age columns are cast to double so every feature has one type.
    - `partitions`: for the training set, 2-3 x total cores. A small table
      loads as a handful of partitions and would leave most cores idle.
    - Columns added for the breakdowns only, never used as features:
        station_id  "NETWORK:station"
        change      what really happened: wetting, drying or steady
                    (LABEL above, below or within CHANGE_STEP)
        max_age     the staler of the two filled lags, in days
    """
    station_group, time_group = groups
    df = (spark.read.parquet(features_dir)
          .filter((F.col("station_group") == station_group)
                  & (F.col("time_group") == time_group))
          .filter(F.col(VARIANTS[variant]["rows"]))
          .withColumn(LABEL, F.col(TARGET) - F.col(PERSISTENCE_COLUMN))
          .withColumn("station_id", F.concat_ws(":", "network", "station"))
          .withColumn("change", F.when(F.col(LABEL) > CHANGE_STEP, "wetting")
                      .when(F.col(LABEL) < -CHANGE_STEP, "drying").otherwise("steady"))
          .withColumn("max_age", F.greatest("sm_mean_lag3_age", "sm_mean_lag7_age")))
    for column in numeric_features(variant):
        df = df.withColumn(column, F.col(column).cast("double"))
    return df.repartition(partitions) if partitions else df


def predict_persistence(df: DataFrame) -> DataFrame:
    """Add prediction = PERSISTENCE_COLUMN. No model."""
    return df.withColumn("prediction", F.col(PERSISTENCE_COLUMN))


def fit_climatology(train: DataFrame, key: str = CLASS_COLUMN,
                    window: int = CLIMATOLOGY_WINDOW_DAYS) -> dict:
    """The usual soil moisture for each climate class on each day of the year.

        clim(c, j) = mean of TARGET over training rows of class c whose day of
                     year is within `window` days of j (the year wraps around)

    Returns {class: {day of year: value}}. The key None holds the same thing
    over every class together, for a class that training never saw.

    - Empty days: if no training row falls inside the window, the window grows
      a day at a time until one does, so the value comes from the nearest days
      that have data.
    - One aggregation in Spark (classes x 366 rows come back); the averaging
      is done on the driver.
    """
    rows = (train.groupBy(key, F.dayofyear("date").alias("doy"))
            .agg(F.sum(TARGET).alias("total"), F.count(TARGET).alias("n")).collect())
    sums: dict = {}
    for r in rows:
        for group in (r[key], None):
            by_day = sums.setdefault(group, {})
            total, n = by_day.get(r["doy"], (0.0, 0))
            by_day[r["doy"]] = (total + r["total"], n + r["n"])

    def smooth(by_day: dict) -> dict:
        out = {}
        for day in range(1, DAYS_IN_YEAR + 1):
            for reach in range(window, DAYS_IN_YEAR // 2 + 1):
                total, n = 0.0, 0
                for k in range(-reach, reach + 1):
                    t, c = by_day.get((day - 1 + k) % DAYS_IN_YEAR + 1, (0.0, 0))
                    total, n = total + t, n + c
                if n:
                    out[day] = total / n
                    break
        return out

    return {group: smooth(by_day) for group, by_day in sums.items()}


def predict_climatology(spark: SparkSession, df: DataFrame, climatology: dict,
                        key: str = CLASS_COLUMN) -> DataFrame:
    """Add prediction = the row's class value for its day of year. No model.

    A class that training never saw gets the all-classes value.
    """
    by_class = spark.createDataFrame(
        [(group, day, value) for group, days in climatology.items() if group is not None
         for day, value in days.items()], f"{key} string, doy int, by_class double")
    everyone = spark.createDataFrame(
        [(day, value) for day, value in climatology.get(None, {}).items()],
        "doy int, everyone double")
    return (df.withColumn("doy", F.dayofyear("date"))
            .join(F.broadcast(by_class), [key, "doy"], "left")
            .join(F.broadcast(everyone), "doy", "left")
            .withColumn("prediction", F.coalesce("by_class", "everyone"))
            .drop("doy", "by_class", "everyone"))


def climatology_table(climatology: dict) -> list[dict]:
    """Long form for climatology.csv: one row per class and day of year."""
    return [{"climate_class": "all" if group is None else group, "day_of_year": day,
             "sm_mean": value}
            for group, days in sorted(climatology.items(), key=lambda kv: str(kv[0]))
            for day, value in sorted(days.items())]


def group_columns(variant: str) -> list[str]:
    """The breakdowns for a variant. Fill adds strict_ok (rows both variants can
    predict vs rows only fill can) and max_age (does a staler lag cost accuracy)."""
    return GROUP_BY + FILL_GROUP_BY if variant == "fill" else GROUP_BY


def evaluate(predictions: DataFrame, model_name: str, set_name: str,
             group_by: list[str] = GROUP_BY) -> list[dict]:
    """The metrics of the module docstring, overall and for every column in group_by.

    Returns rows with METRIC_COLUMNS except skill, which add_skill() fills in.
    One small aggregation per grouping; the results are collected to the driver.
    """
    error = F.col("prediction") - F.col(TARGET)
    stats = [F.count(F.lit(1)).alias("n"),
             F.avg(F.abs(error)).alias("mae"),
             F.sqrt(F.avg(error * error)).alias("rmse"),
             F.avg(error).alias("bias"),
             F.percentile_approx(F.abs(error), 0.9).alias("p90_abs_error"),
             F.avg(error * error).alias("mse"),
             F.var_pop(TARGET).alias("var_y")]
    names = ("n", "mae", "rmse", "bias", "p90_abs_error")

    def row(column: str, group, r) -> dict:
        r2 = 1.0 - r["mse"] / r["var_y"] if r["var_y"] else None   # undefined when y never varies
        return dict({"model": model_name, "set": set_name, "group_by": column, "group": group,
                     "r2": r2}, **{name: r[name] for name in names})

    rows = []
    overall = predictions.agg(*stats).first()
    if overall["n"]:
        rows.append(row("all", "all", overall))
    for column in group_by:
        for r in predictions.groupBy(column).agg(*stats).orderBy(column).collect():
            rows.append(row(column, r[column], r))
    return rows


def keep_predictions(predictions: DataFrame, model_name: str, set_name: str) -> DataFrame:
    """The columns worth saving per row, tagged with the model and the set."""
    return (predictions.select(*PREDICTION_COLUMNS)
            .withColumn("model", F.lit(model_name)).withColumn("set", F.lit(set_name)))


def write_predictions(tables: list[DataFrame], predictions_dir: str) -> None:
    """Write every row's prediction as Parquet (HDFS is fine), for plots:
    predicted vs measured, error over time at one station, error maps."""
    out = tables[0]
    for more in tables[1:]:
        out = out.unionByName(more)
    out.write.mode("errorifexists").partitionBy("model", "set").parquet(predictions_dir)


def set_sizes(train: DataFrame, sets: dict[str, DataFrame]) -> dict[str, int]:
    """Rows and stations of the training set and of every scored set, for params.csv."""
    sizes = {}
    for name, df in dict({"train": train}, **sets).items():
        r = df.agg(F.count(F.lit(1)).alias("rows"),
                   F.countDistinct("station_id").alias("stations")).first()
        sizes[f"{name}_rows"], sizes[f"{name}_stations"] = r["rows"], r["stations"]
    return sizes


def run_info(spark: SparkSession, started: float) -> dict:
    """Where and how long the run took, for params.csv. `started` = perf_counter() at the top."""
    return {"spark_version": spark.version, "master": spark.sparkContext.master,
            "default_parallelism": spark.sparkContext.defaultParallelism,
            "seconds": round(perf_counter() - started, 1),
            "finished_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")}


def add_skill(rows: list[dict]) -> list[dict]:
    """Add skill = 1 - MAE / MAE of persistence on the same rows, and rmse_skill
    the same way with RMSE. Both are 0 for persistence itself.

    Above 0 beats persistence, below 0 is worse.
    """
    baseline = {(r["set"], r["group_by"], r["group"]): r
                for r in rows if r["model"] == "persistence"}
    for r in rows:
        base = baseline.get((r["set"], r["group_by"], r["group"]))
        r["skill"] = 1.0 - r["mae"] / base["mae"] if base and base["mae"] else None
        r["rmse_skill"] = 1.0 - r["rmse"] / base["rmse"] if base and base["rmse"] else None
    return rows


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def write_run(out_dir: str, metrics: list[dict], params: dict,
              extra: dict[str, tuple[list[str], list[dict]]] | None = None) -> None:
    """Write metrics.csv and params.csv to out_dir, plus any extra tables.

    extra maps a file name to (columns, rows), e.g. coefficients.csv.
    out_dir is a normal folder on the driver's disk, not HDFS: the tables are
    a few hundred rows and were already collected.
    """
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    write_csv(out / "metrics.csv", METRIC_COLUMNS, metrics)
    write_csv(out / "params.csv", ["setting", "value"],
              [{"setting": k, "value": v} for k, v in sorted(params.items())])
    for name, (columns, rows) in (extra or {}).items():
        write_csv(out / name, columns, rows)


def _signed(value, digits: int = 3) -> str:
    return "n/a" if value is None else f"{value:+.{digits}f}"


def print_overall(metrics: list[dict]) -> None:
    """Print one line per set and model: the headline table."""
    print()
    print("Overall. Errors in m3/m3. Skill = 1 - error / persistence error; above 0 is better.")
    print(f"{'set':<24}{'model':<13}{'n':>9}{'MAE':>10}{'RMSE':>10}{'R2':>9}{'bias':>10}"
          f"{'p90':>10}{'MAE skill':>11}{'RMSE skill':>12}")
    for r in metrics:
        if r["group_by"] == "all":
            r2 = "n/a" if r["r2"] is None else f"{r['r2']:.4f}"
            print(f"{r['set']:<24}{r['model']:<13}{r['n']:>9,}{r['mae']:>10.5f}{r['rmse']:>10.5f}"
                  f"{r2:>9}{r['bias']:>+10.5f}{r['p90_abs_error']:>10.5f}"
                  f"{_signed(r['skill']):>11}{_signed(r['rmse_skill']):>12}")


def print_breakdowns(metrics: list[dict], group_bys: tuple[str, ...] = PRINTED_BREAKDOWNS) -> None:
    """Print MAE per group for every set: one row per group, one column per model.

    Trained models show their MAE skill in brackets. The full breakdowns
    (month, year, climate class, station, ...) are in metrics.csv.
    """
    models = list(dict.fromkeys(r["model"] for r in metrics))
    for set_name in dict.fromkeys(r["set"] for r in metrics):
        for group_by in group_bys:
            rows = [r for r in metrics if r["set"] == set_name and r["group_by"] == group_by]
            if not rows:
                continue
            cell = {(r["group"], r["model"]): r for r in rows}
            print()
            print(f"{set_name}, by {group_by}: MAE (MAE skill)")
            print(f"{group_by:<12}{'n':>9}" + "".join(f"{m:>20}" for m in models))
            for group in dict.fromkeys(r["group"] for r in rows):
                line = f"{str(group):<12}{cell[(group, models[0])]['n']:>9,}"
                for m in models:
                    r = cell.get((group, m))
                    if r is None:
                        text = "n/a"
                    elif m == "persistence":
                        text = f"{r['mae']:.5f}"
                    else:
                        text = f"{r['mae']:.5f} ({_signed(r['skill'])})"
                    line += f"{text:>20}"
                print(line)


def print_files(out_dir: str, predictions_dir: str | None, seconds: float) -> None:
    """Say where the results went and how long the run took."""
    print()
    print(f"Result tables: {Path(out_dir).resolve()}")
    for name in sorted(p.name for p in Path(out_dir).glob("*.csv")):
        print(f"    {name}")
    if predictions_dir:
        print(f"Predictions:   {predictions_dir}")
    print(f"Took {seconds:.1f} s")


def load_sets(spark: SparkSession, features_dir: str, variant: str, final: bool,
              partitions: int | None = None) -> tuple[DataFrame, dict[str, DataFrame]]:
    """Return (train, {set name: table}) for a variant, all cached."""
    train = load_set(spark, features_dir, TRAIN_SET, variant, partitions).cache()
    scored_on = dict(VAL_SET, **TEST_SETS) if final else dict(VAL_SET)
    sets = {name: load_set(spark, features_dir, groups, variant).cache()
            for name, groups in scored_on.items()}
    return train, sets


def add_common_args(parser) -> None:
    """The options every training job takes."""
    parser.add_argument("features_dir", help="Features Parquet from build_features.py.")
    parser.add_argument("out_dir", help="Local folder for the result CSVs.")
    parser.add_argument("--variant", choices=tuple(VARIANTS), default="drop",
                        help="drop: strict_ok rows, exact lags. fill: fill_ok rows, "
                             "filled lags and their age.")
    parser.add_argument("--no-attributes", action="store_true",
                        help="Leave the station attributes out of the features.")
    parser.add_argument("--partitions", type=int, default=None,
                        help="Partitions for the training table: 2-3 x total cores.")
    parser.add_argument("--final", action="store_true",
                        help="Also score the three test sets. Use once, at the end.")
    parser.add_argument("--predictions-dir", default=None,
                        help="Also write every row's prediction here as Parquet (a NEW folder).")
