"""Step 3: the random forest. Try a grid of settings, keep the best, refit it, predict.

Needs to exist already:
    DATA/features_h<H>/    from preprocess.py

    spark-submit --driver-memory 4g pipeline/jobs/random_forest.py DATA RESULTS
                 [--horizons 1 3 7] [--lag-policy fill|strict] [--no-static]
                 [--trees 50 100 200] [--depths 5 10 15] [--max-memory-mb 256] [--no-refit]
                 [--save-model]

Three variants, named after their options. Each writes its own files, so they can be
scored together:
    rf             (default) filled lags: the same days the baselines use
    rf_strict      --lag-policy strict: only days whose three moisture lags are exact
    rf_no_static   --no-static: without location, elevation, soil, climate class, land cover

Writes, for variant V:
    DATA/V_predictions_h<H>/    one row per station-day and model (scripts/evaluate.py reads this)
    RESULTS/V_grid.csv          every setting tried: validation MAE, RMSE, bias, seconds
    RESULTS/V_metrics.csv       forest and persistence on the same days, per horizon and group
    RESULTS/V_importances.csv   which inputs the chosen forest leaned on
    RESULTS/V_run.json
and, with --save-model (off by default: nothing downstream needs the model):
    DATA/V_model_h<H>/forest         the forest that predicts the test groups, in Spark's own
                                     format (RandomForestRegressionModel.load reads it back)
    DATA/V_model_h<H>/preparation    the fitted input steps that go with it (PipelineModel.load)
    RESULTS/V_splits.csv             every node of those forests: tree, children, the input and
                                     threshold it splits on, gain, rows reaching it. For
                                     looking at what the trees do without Spark.

How it works:
    - The forest predicts the CHANGE in moisture since the newest known day; that day's
      value is added back. It starts from persistence and only has to learn the change.
    - Filled lags: when the day exactly 3 or 7 back has no reading, the nearest earlier one
      (at most 3 days older) stands in, and its age is an input too.
    - Each setting is fit on training stations and judged by MAE on validation days with
      exact lags, whatever the lag policy, so rf and rf_strict are chosen on the same days.
    - The winning setting is fit again on training + validation days, and that forest
      predicts the test groups. Validation predictions still come from the training-only
      forest. --no-refit skips this.

Same model as the team's jobs/train_rf.py (delta mode, --lag-policy, --no-static) with
scripts/export_rf_validation.py and scripts/finalize_rf.py. Two differences: validation
predictions are written for every validation day, not only those with exact lags, and
--no-static runs its own grid unless --trees and --depths pin one setting.

--max-memory-mb: memory Spark may use for split statistics in one pass over the data. More
grows more tree nodes per pass, and can change the result slightly, so keep the default
when comparing with the team's numbers.
"""
import argparse
from time import perf_counter

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import functions as F

from common import RunLog, start_spark, stop_if_missing, stop_if_present, write_csv

SEED = 435
TARGET = "sm_mean"
NEWEST_KNOWN = "sm_mean_lag1"       # what persistence predicts
NUMBER_INPUTS = ["sm_mean_lag1", "sm_mean_lag3", "sm_mean_lag7",
                 "ts_mean_lag1", "ts_mean_lag3", "ts_mean_lag7",
                 "ta_mean_lag1", "ta_mean_lag3", "ta_mean_lag7",
                 "p_sum_1d", "p_sum_3d", "p_sum_7d", "has_precip",
                 "sd_mean_lag1", "sweq_mean_lag1", "has_snow",
                 "doy_sin", "doy_cos", "latitude", "longitude", "elevation",
                 "clay_fraction", "sand_fraction", "silt_fraction"]
CATEGORY_INPUTS = ["climate_kg", "landcover"]
STATION_NUMBERS = ["latitude", "longitude", "elevation", "clay_fraction", "sand_fraction", "silt_fraction"]
LAGS_THAT_CAN_BE_FILLED = ["sm_mean_lag3", "sm_mean_lag7"]
ROW_LABELS = ["network", "station", "date", "season", "climate_kg", "station_group", "time_group", TARGET]


def choose_inputs(lag_policy, no_static):
    """The number and category columns this variant gives the forest."""
    numbers, categories = list(NUMBER_INPUTS), list(CATEGORY_INPUTS)
    if lag_policy == "fill":
        numbers = [name + "_fill" if name in LAGS_THAT_CAN_BE_FILLED else name for name in numbers]
        numbers += [name + "_age" for name in LAGS_THAT_CAN_BE_FILLED]
    if no_static:
        numbers = [name for name in numbers if name not in STATION_NUMBERS]
        categories = []
    return numbers, categories


def is_temperature(name):
    """Temperatures may be missing and get the median; every other number must be present."""
    return name.startswith(("ts_", "ta_"))


def load_rows(spark, path, numbers, categories, usable_flag):
    """Usable days, labelled with their group. `has_gap` marks a row missing a required
    input; main() stops if there are any."""
    station, time = F.col("station_group"), F.col("time_group")
    group = (F.when((station == "train") & (time == "train"), "train")
             .when((station == "val") & (time == "train"), "val")
             .when((station == "train") & (time == "test"), "T1_future")
             .when((station == "test") & (time == "train"), "T2_new_stations")
             .when((station == "test") & (time == "test"), "T3_both"))
    rows = (spark.read.parquet(path)
            .filter(F.col(usable_flag))
            .select(*ROW_LABELS,
                    *[F.col(name).cast("double").alias(name) for name in numbers],
                    *[name for name in categories if name not in ROW_LABELS],
                    F.col("strict_ok").alias("has_exact_lags"),
                    group.alias("group"))
            .filter(F.col("group").isNotNull()))

    has_gap = F.lit(False)
    for name in numbers + [TARGET]:
        is_missing = F.col(name).isNull() | F.isnan(name) | (F.abs(F.col(name)) == float("inf"))
        if is_temperature(name):
            rows = rows.withColumn(name, F.when(is_missing, F.lit(None)).otherwise(F.col(name)))
        else:
            has_gap = has_gap | is_missing
    return rows.withColumn("has_gap", has_gap.cast("int"))


def learn_input_preparation(rows, numbers, categories):
    """Fill missing temperatures with the median, number the categories, and put all inputs
    into one vector, all learned from `rows`.
    Returns the fitted steps, the input names in vector order, and how many bins the forest
    needs (at least one per category)."""
    temperatures = [name for name in numbers if is_temperature(name)]
    input_names = ([name + "_imputed" if is_temperature(name) else name for name in numbers]
                   + [name + "_index" for name in categories])
    preparation = Pipeline(stages=[
        Imputer(strategy="median", inputCols=temperatures,
                outputCols=[name + "_imputed" for name in temperatures]),
        *[StringIndexer(inputCol=name, outputCol=name + "_index", handleInvalid="keep")
          for name in categories],
        VectorAssembler(inputCols=input_names, outputCol="features", handleInvalid="error"),
    ]).fit(rows)
    category_counts = [len(stage.labels) + 1 for stage in preparation.stages if hasattr(stage, "labels")]
    return preparation, input_names, max([32] + category_counts)


def fit_forest(prepared_rows, trees, depth, bins, max_memory_mb):
    return RandomForestRegressor(
        labelCol="change", featuresCol="features",
        numTrees=trees, maxDepth=depth, maxBins=bins,
        featureSubsetStrategy="onethird",           # each split looks at a random third of the inputs
        seed=SEED, maxMemoryInMB=max_memory_mb,
    ).fit(prepared_rows)


def prepare_for_training(preparation, rows):
    return (preparation.transform(rows)
            .withColumn("change", F.col(TARGET) - F.col(NEWEST_KNOWN))
            .select("features", "change"))


def prepare_for_prediction(preparation, rows):
    return preparation.transform(rows).select(*ROW_LABELS, "group", "has_exact_lags", NEWEST_KNOWN, "features")


def add_forest_prediction(forest, prepared_rows):
    return (forest.transform(prepared_rows)
            .withColumn("forest", F.col("prediction") + F.col(NEWEST_KNOWN))
            .drop("prediction"))


def score(predictions, split_by=()):
    """Rows, MAE, RMSE and bias for the forest and for persistence, in one pass."""
    sums = [F.count("*").alias("rows")]
    for model, column in (("forest", "forest"), ("persistence", NEWEST_KNOWN)):
        error = F.col(column) - F.col(TARGET)
        sums += [F.avg(F.abs(error)).alias(f"{model}_mae"),
                 F.sqrt(F.avg(error * error)).alias(f"{model}_rmse"),
                 F.avg(error).alias(f"{model}_bias")]
    return [row.asDict() for row in predictions.groupBy(*split_by).agg(*sums).collect()]


def choose_best_forest(train_ready, selection_ready, bins, args, horizon, grid_log):
    """One forest per setting, judged by MAE on the selection days. Shallow forests go
    first: they are quick, so a run stopped early still has them."""
    best = None
    for depth in sorted(args.depths):
        for trees in sorted(args.trees):
            started = perf_counter()
            forest = fit_forest(train_ready, trees, depth, bins, args.max_memory_mb)
            seconds = perf_counter() - started
            result = score(add_forest_prediction(forest, selection_ready))[0]
            grid_log.append([horizon, trees, depth, result["rows"], f"{result['forest_mae']:.6f}",
                             f"{result['forest_rmse']:.6f}", f"{result['forest_bias']:.6f}",
                             f"{seconds:.1f}", 0])
            print(f"  h{horizon} trees={trees} depth={depth}: validation MAE {result['forest_mae']:.5f} "
                  f"RMSE {result['forest_rmse']:.5f}  ({seconds:.0f} s)", flush=True)
            if best is None or result["forest_mae"] < best["mae"]:
                best = dict(mae=result["forest_mae"], forest=forest, trees=trees, depth=depth,
                            log_row=len(grid_log) - 1)
    grid_log[best["log_row"]][-1] = 1               # the "chosen" column
    return best


MOST_NODES_LISTED = 200_000        # a deep forest has millions of nodes; the CSV is for small ones


def save_model(spark, forest, preparation, input_names, folder, horizon):
    """Save the forest and its input steps, and return its nodes as rows for V_splits.csv.
    The node table is read back from the saved model: PySpark does not expose the nodes of a
    fitted tree, the saved format does. Listing the nodes is an extra: if it fails, the
    model is still saved and the run goes on."""
    forest.save(f"{folder}/forest")
    preparation.save(f"{folder}/preparation")
    if forest.totalNumNodes > MOST_NODES_LISTED:
        print(f"  h{horizon}: {forest.totalNumNodes} nodes, too many to list in the splits table", flush=True)
        return []
    try:
        node, split = "nodeData.", "nodeData.split."
        nodes = (spark.read.parquet(f"{folder}/forest/data")
                 .select("treeID", node + "id", node + "leftChild", node + "rightChild",
                         split + "featureIndex", split + "leftCategoriesOrThreshold", split + "numCategories",
                         node + "gain", node + "impurity", node + "rawCount", node + "prediction")
                 .orderBy("treeID", "id").collect())
    except Exception as problem:        # the saved layout is Spark's own and may change between versions
        print(f"  h{horizon}: model saved, but its nodes could not be listed: {problem}", flush=True)
        return []
    rows = []
    for n in nodes:
        is_leaf = n["leftChild"] < 0
        by_category = not is_leaf and n["numCategories"] >= 0
        values = [] if is_leaf else list(n["leftCategoriesOrThreshold"])
        rows.append([horizon, n["treeID"], n["id"], n["leftChild"], n["rightChild"],
                     "" if is_leaf else input_names[n["featureIndex"]],
                     "" if is_leaf or by_category else f"{values[0]:.6g}",          # goes left when input <= threshold
                     " ".join(f"{v:g}" for v in values) if by_category else "",     # category numbers that go left
                     "" if is_leaf else f"{n['gain']:.6g}", f"{n['impurity']:.6g}", n["rawCount"],
                     f"{n['prediction']:.6g}"])
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("data")
    parser.add_argument("results")
    parser.add_argument("--horizons", type=int, nargs="+", default=[1, 3, 7], choices=(1, 3, 7))
    parser.add_argument("--lag-policy", choices=("fill", "strict"), default="fill")
    parser.add_argument("--no-static", action="store_true", help="leave out the station attributes")
    parser.add_argument("--trees", type=int, nargs="+", default=[50, 100, 200])
    parser.add_argument("--depths", type=int, nargs="+", default=[5, 10, 15])
    parser.add_argument("--max-memory-mb", type=int, default=256)
    parser.add_argument("--no-refit", action="store_true")
    parser.add_argument("--save-model", action="store_true", help="keep the fitted forests and list their splits")
    args = parser.parse_args()
    data, results = args.data.rstrip("/"), args.results.rstrip("/")

    variant = "rf" + ("_strict" if args.lag_policy == "strict" else "") + ("_no_static" if args.no_static else "")
    numbers, categories = choose_inputs(args.lag_policy, args.no_static)
    usable_flag = "fill_ok" if args.lag_policy == "fill" else "strict_ok"

    spark = start_spark(f"ismn-{variant}")
    stop_if_missing(spark, [f"{data}/features_h{h}" for h in args.horizons])
    stop_if_present(spark, [f"{data}/{variant}_predictions_h{h}" for h in args.horizons])
    if args.save_model:
        stop_if_present(spark, [f"{data}/{variant}_model_h{h}" for h in args.horizons])
    log = RunLog(spark, dict(vars(args), variant=variant, number_inputs=numbers, category_inputs=categories))

    grid_log, metrics, importances, splits = [], [], [], []
    for horizon in args.horizons:
        rows = load_rows(spark, f"{data}/features_h{horizon}", numbers, categories, usable_flag).cache()
        counts = {row["group"]: (row["rows"], row["rows_with_gaps"]) for row in
                  rows.groupBy("group").agg(F.count("*").alias("rows"),
                                            F.sum("has_gap").alias("rows_with_gaps")).collect()}
        if any(with_gaps for _, with_gaps in counts.values()):
            raise SystemExit(f"h{horizon}: some rows miss a required input (rows, rows with gaps): {counts}")
        if "train" not in counts or "val" not in counts:
            raise SystemExit(f"h{horizon}: need both training and validation rows, got {counts}")
        train = rows.filter(F.col("group") == "train")
        validation = rows.filter(F.col("group") == "val")
        test = rows.filter(~F.col("group").isin("train", "val"))
        log.step(f"load h{horizon}", **{group: n for group, (n, _) in counts.items()})

        # The input vectors are built once and cached; every forest in the grid reuses them.
        # The two counts further down fill those caches.
        preparation, input_names, bins = learn_input_preparation(train, numbers, categories)
        train_ready = prepare_for_training(preparation, train).cache()
        validation_ready = prepare_for_prediction(preparation, validation).cache()
        selection_ready = validation_ready.filter(F.col("has_exact_lags"))
        train_ready.count(), validation_ready.count()
        best = choose_best_forest(train_ready, selection_ready, bins, args, horizon, grid_log)
        ranked = sorted(zip(input_names, best["forest"].featureImportances.toArray()),
                        key=lambda pair: -pair[1])
        importances += [[horizon, name, f"{weight:.6f}"] for name, weight in ranked]
        log.step(f"grid h{horizon}", trees=best["trees"], depth=best["depth"],
                 forests_fit=len(args.trees) * len(args.depths))

        # Validation: the training-only forest. Test groups: the refit one.
        predictions = add_forest_prediction(best["forest"], validation_ready)
        if args.no_refit:
            final_preparation, final_forest = preparation, best["forest"]
        else:
            train_and_validation = train.unionByName(validation)
            final_preparation, input_names, bins = learn_input_preparation(train_and_validation, numbers, categories)
            final_forest = fit_forest(prepare_for_training(final_preparation, train_and_validation),
                                      best["trees"], best["depth"], bins, args.max_memory_mb)
        if args.save_model:
            splits += save_model(spark, final_forest, final_preparation, input_names,
                                 f"{data}/{variant}_model_h{horizon}", horizon)
        test_predictions = add_forest_prediction(final_forest, prepare_for_prediction(final_preparation, test))
        predictions = predictions.unionByName(test_predictions).drop("features").cache()

        for result in score(predictions, ["group"]):
            for model, label in (("forest", variant), ("persistence", "persistence")):
                skill = 1 - result[f"{model}_mae"] / result["persistence_mae"]
                metrics.append([horizon, result["group"], label, result["rows"],
                                f"{result[f'{model}_mae']:.5f}", f"{result[f'{model}_rmse']:.5f}",
                                f"{result[f'{model}_bias']:.5f}", f"{skill:.4f}"])
        log.step(f"refit and score h{horizon}", refit=not args.no_refit)

        # scripts/evaluate.py wants one row per model, and calls the group "cell".
        # Persistence is written too, so this folder can be scored by itself.
        (predictions.withColumnRenamed("forest", variant)
         .withColumnRenamed(NEWEST_KNOWN, "persistence").withColumnRenamed("group", "cell")
         .unpivot(ROW_LABELS + ["cell"], [variant, "persistence"], "model", "pred")
         .withColumn("horizon", F.lit(horizon))
         .write.mode("errorifexists").partitionBy("model")
         .parquet(f"{data}/{variant}_predictions_h{horizon}"))
        log.step(f"write h{horizon}")
        for table in (predictions, train_ready, validation_ready, rows):
            table.unpersist()
    spark.stop()

    write_csv(f"{results}/{variant}_grid.csv",
              ["horizon", "numTrees", "maxDepth", "val_rows_exact_lags", "val_mae", "val_rmse", "val_bias",
               "seconds", "chosen"], grid_log)
    write_csv(f"{results}/{variant}_metrics.csv",
              ["horizon", "cell", "model", "n", "mae", "rmse", "bias", "skill_vs_persistence"],
              sorted(metrics, key=lambda row: (row[0], row[1], row[2])))
    write_csv(f"{results}/{variant}_importances.csv", ["horizon", "feature", "importance"], importances)
    if splits:
        write_csv(f"{results}/{variant}_splits.csv",
                  ["horizon", "tree", "node", "left_child", "right_child", "feature", "threshold",
                   "categories_left", "gain", "impurity", "rows", "prediction"], splits)
    log.save(f"{results}/{variant}_run.json")


if __name__ == "__main__":
    main()
