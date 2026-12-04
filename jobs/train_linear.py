"""Task #9 baselines: persistence and a linear regression on the features table.

Runs on the Spark cluster.

Input
-----
FEATURES_DIR : Parquet from jobs/build_features.py, one table per horizon.

Output (small CSV files in a normal folder, for the report's tables)
--------------------------------------------------------------------
metrics.csv       model, set, group_by, group, n, mae, rmse, r2, bias, p90_abs_error,
                  skill, rmse_skill
coefficients.csv  model, feature, coefficient, train_std, effect_per_std, std_error, p_value
climate_classes.csv  climate class, training rows and stations, own model or pooled
climatology.csv   climate class, day of year, the climatology value
imputation.csv    feature, train_median, train_null_share
params.csv        settings, rows and stations per set, fit quality on train, runtime
--predictions-dir also writes every row's prediction as Parquet.

Models
------
persistence : prediction = the newest known soil moisture (sm_mean_lag1).
              No training. The baseline every other model must beat.
climatology : the usual value for the row's climate class on that day of the
              year, from the training rows. No training. A weak baseline at
              one day ahead; it shows how much "yesterday" is worth.
linear      : Spark LinearRegression on the numeric features, squared-error
              loss. See build_linear_baseline() for the formula.
linear_by_climate : one squared-error model per climate class, see
              fit_by_class(). The drying rate and the response to rain and
              snow may then differ by climate, which one pooled model cannot do.
huber       : the same model with Huber loss, which follows the typical day
              more and the rare large jump less. On by default; --no-huber
              skips it (it is iterative, so it costs more on a large table).

Loss, with r = delta - delta_hat and s a noise scale fitted with the model:
    squared : r^2                                   aims at the mean change
    huber   : r^2 / 2            if |r| <= epsilon * s
              epsilon * s * (|r| - epsilon * s / 2)  otherwise
              -> squared for small errors, absolute for large ones. A smaller
              epsilon (it must stay above 1) leans further toward absolute
              error, which is what MAE scores.

Rows, variants and metrics are defined once in jobs/model_common.py, so a
later forest job can be scored on the same rows.

Cost: least squares needs one pass over the training rows to build an
F x F matrix (F = number of features, about 25), solved on the driver.
Huber has no closed form: L-BFGS, one pass over the training rows per
iteration, up to maxIter (100) of them. No shuffle of rows in either.

Usage:
    spark-submit jobs/train_linear.py FEATURES_DIR OUT_DIR
        [--variant drop] [--no-attributes] [--final] [--partitions 48]
        [--predictions-dir DIR] [--no-huber] [--huber-epsilon 1.35] [--no-by-climate]
"""
from __future__ import annotations

import argparse
from time import perf_counter

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from model_common import (CLASS_COLUMN, IMPUTED_FEATURES, LABEL, PERSISTENCE_COLUMN,
                          add_common_args, add_skill, build_spark, climatology_table, evaluate,
                          fit_climatology, group_columns, keep_predictions, predict_climatology,
                          load_sets, numeric_features, predict_persistence, print_breakdowns,
                          print_files, print_overall, run_info, set_sizes, write_predictions,
                          write_run)


# model name -> Spark's name for its loss. "linear" always runs.
TASK = "#9"                        # the team issue these outputs belong to
LOSSES = {"linear": "squaredError", "huber": "huber"}
DEFAULT_HUBER_EPSILON = 1.35       # Spark's default
# Left out of the linear models only. clay + sand + silt = 100 at every
# station, so with an intercept the third column is redundant and the
# least-squares solution is not unique. A forest is not bothered by this.
LINEAR_SKIPS = ("silt_fraction",)
BY_CLASS = "linear_by_climate"     # model name of the per-climate-class regression
# A class needs this many training stations to get its own model; smaller
# classes are predicted by the pooled "linear" model.
MIN_CLASS_STATIONS = 5


def build_linear_baseline(features: list[str], loss: str = "squaredError",
                          epsilon: float = DEFAULT_HUBER_EPSILON) -> Pipeline:
    """Imputer -> VectorAssembler -> LinearRegression on LABEL. Numeric features only.

        delta_hat = b0 + sum_j b_j * x_j        fitted by least squares on train
        prediction = PERSISTENCE_COLUMN + delta_hat

    Notes
    -----
    - No penalty (regParam = 0): plain least squares, nothing to tune.
    - Fitting the change instead of the level gives the same predictions here,
      because PERSISTENCE_COLUMN is itself a feature: its coefficient just
      moves by 1. The change is used so the forest and this share one label.
    - The imputer learns its medians when the pipeline is fitted, so they come
      from the training rows only.
    - `loss` is "squaredError" or "huber"; `epsilon` is only used by huber.
    """
    imputed = [c for c in features if c in IMPUTED_FEATURES]
    assembled = [f"{c}_imp" if c in imputed else c for c in features]
    return Pipeline(stages=[
        Imputer(strategy="median", inputCols=imputed,
                outputCols=[f"{c}_imp" for c in imputed]),
        VectorAssembler(inputCols=assembled, outputCol="features", handleInvalid="error"),
        LinearRegression(featuresCol="features", labelCol=LABEL,
                         predictionCol="delta_hat", regParam=0.0,
                         loss=loss, epsilon=epsilon),
    ])


def predict_linear(model: PipelineModel, df: DataFrame) -> DataFrame:
    """Add prediction = PERSISTENCE_COLUMN + the fitted change."""
    return (model.transform(df)
            .withColumn("prediction", F.col(PERSISTENCE_COLUMN) + F.col("delta_hat")))


def linear_coefficients(model: PipelineModel, features: list[str],
                        stds: dict, model_name: str) -> list[dict]:
    """One row per feature for one fitted model, intercept first.

        coefficient     change in predicted delta per unit of the feature
        train_std       the feature's standard deviation on train
        effect_per_std  coefficient * train_std: features in different units
                        become comparable, in m3/m3 per typical swing
        std_error, p_value   from the least-squares fit, when Spark can give them
                             (never for huber)
    `stds` is feature_stds(), computed once and shared by the models.
    """
    fitted = model.stages[-1]
    try:
        errors = list(fitted.summary.coefficientStandardErrors)
        p_values = list(fitted.summary.pValues)
    except Exception:   # not available for every solver; the fit itself is unaffected
        errors = p_values = [None] * (len(features) + 1)
    rows = [{"model": model_name, "feature": "intercept",
             "coefficient": float(fitted.intercept),
             "train_std": None, "effect_per_std": None,
             "std_error": errors[-1], "p_value": p_values[-1]}]   # Spark lists the intercept last
    for i, (name, value) in enumerate(zip(features, fitted.coefficients)):
        std = stds[name]
        rows.append({"model": model_name, "feature": name,
                     "coefficient": float(value), "train_std": std,
                     "effect_per_std": float(value) * std if std is not None else None,
                     "std_error": errors[i], "p_value": p_values[i]})
    return rows


def feature_stds(train: DataFrame, features: list[str]) -> dict:
    """Each feature's standard deviation on train."""
    return train.agg(*[F.stddev(c).alias(c) for c in features]).first().asDict()


def fit_summary(model: PipelineModel, model_name: str) -> dict:
    """Fit quality on train for params.csv, keys prefixed with the model name."""
    fitted = model.stages[-1]
    out = {}
    try:
        summary = fitted.summary
        out[f"{model_name}_train_r2_of_delta"] = summary.r2
        out[f"{model_name}_train_rmse_of_delta"] = summary.rootMeanSquaredError
        out[f"{model_name}_iterations"] = summary.totalIterations
    except Exception:   # a summary is a nice-to-have; the predictions do not need it
        pass
    if fitted.getLoss() == "huber":
        out[f"{model_name}_scale"] = fitted.scale      # the fitted s of the loss formula
    return out


def fit_by_class(train: DataFrame, features: list[str]) -> tuple[dict, list[dict]]:
    """Fit one squared-error model per climate class.

        delta_hat = b0[c] + sum_j b_j[c] * x_j        c = the row's climate class

    Same as the pooled model with every coefficient free to differ by class.

    - `features` should not hold the station attributes: inside one class
      there are few stations, so latitude, elevation and the soil columns
      would fit each station's average instead of a real effect.
    - A class with fewer than MIN_CLASS_STATIONS training stations gets no
      model of its own.
    - Cost: one pass over each class's rows, so about one pass over train in all.

    Returns ({class: fitted pipeline}, rows for climate_classes.csv).
    """
    counts = (train.groupBy(CLASS_COLUMN)
              .agg(F.count(F.lit(1)).alias("rows"),
                   F.countDistinct("station_id").alias("stations")).collect())
    models, table = {}, []
    for r in sorted(counts, key=lambda r: str(r[CLASS_COLUMN])):
        name = r[CLASS_COLUMN]
        own = name is not None and r["stations"] >= MIN_CLASS_STATIONS
        row = {"climate_class": name, "train_rows": r["rows"], "train_stations": r["stations"],
               "model": "own" if own else "pooled", "train_r2_of_delta": None}
        if own:
            models[name] = build_linear_baseline(features).fit(
                train.filter(F.col(CLASS_COLUMN) == name))
            row["train_r2_of_delta"] = fit_summary(models[name], "m").get("m_train_r2_of_delta")
        table.append(row)
    return models, table


def predict_by_class(models: dict, pooled: PipelineModel, df: DataFrame) -> DataFrame:
    """Predict each row with its climate class's model, or with `pooled` if it has none."""
    keep = df.columns + ["prediction"]
    has_own = F.col(CLASS_COLUMN).isin(list(models))
    parts = [predict_linear(pooled, df.filter(~F.coalesce(has_own, F.lit(False)))).select(*keep)]
    for name, model in models.items():
        parts.append(predict_linear(model, df.filter(F.col(CLASS_COLUMN) == name)).select(*keep))
    out = parts[0]
    for more in parts[1:]:
        out = out.unionByName(more)
    return out


def set_sizes_text(params: dict, names: list[str]) -> str:
    """'train 163,100 (161)   val 33,233 (35)' from the set_sizes() entries in params."""
    return "   ".join(f"{n} {params[f'{n}_rows']:,} ({params[f'{n}_stations']:,})" for n in names)


def print_effects(coefficients: list[dict], top: int = 8) -> None:
    """Print each model's largest effects: coefficient x the feature's spread on train."""
    for model_name in dict.fromkeys(r["model"] for r in coefficients):
        rows = [r for r in coefficients
                if r["model"] == model_name and r["effect_per_std"] is not None]
        rows.sort(key=lambda r: abs(r["effect_per_std"]), reverse=True)
        print()
        print(f"{model_name}: largest effects, in m3/m3 of predicted change per typical "
              f"swing of the feature")
        for r in rows[:top]:
            print(f"    {r['feature']:<22}{r['effect_per_std']:>+10.5f}")


def imputation_table(model: PipelineModel, train: DataFrame) -> list[dict]:
    """The median each feature's gaps were filled with, and how many gaps train had."""
    medians = model.stages[0].surrogateDF.first().asDict()
    total = train.count()
    nulls = train.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in medians]).first()
    return [{"feature": c, "train_median": medians[c],
             "train_null_share": nulls[c] / total if total else None} for c in medians]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    add_common_args(parser)
    parser.add_argument("--no-huber", action="store_true",
                        help="Fit the squared-error model only. Huber is iterative; "
                             "skip it when a pass over the training table is slow.")
    parser.add_argument("--no-by-climate", action="store_true",
                        help="Skip the per-climate-class regression.")
    parser.add_argument("--huber-epsilon", type=float, default=DEFAULT_HUBER_EPSILON,
                        help="Above 1. Smaller leans further toward absolute error.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    started = perf_counter()
    spark = build_spark("ismn-task9-baselines")
    features = [f for f in numeric_features(args.variant, attributes=not args.no_attributes)
                if f not in LINEAR_SKIPS]
    groups = group_columns(args.variant)
    train, sets = load_sets(spark, args.features_dir, args.variant, args.final, args.partitions)

    losses = {name: loss for name, loss in LOSSES.items()
              if not (name == "huber" and args.no_huber)}
    models = {name: build_linear_baseline(features, loss, args.huber_epsilon).fit(train)
              for name, loss in losses.items()}

    climatology = fit_climatology(train)
    class_models, class_table = {}, []
    if not args.no_by_climate:
        class_features = [f for f in numeric_features(args.variant, attributes=False)
                          if f not in LINEAR_SKIPS]
        class_models, class_table = fit_by_class(train, class_features)

    metrics, saved = [], []
    for name, df in sets.items():
        scored = {"persistence": predict_persistence(df),
                  "climatology": predict_climatology(spark, df, climatology)}
        scored.update({m: predict_linear(model, df) for m, model in models.items()})
        if not args.no_by_climate:
            scored[BY_CLASS] = predict_by_class(class_models, models["linear"], df)
        for model_name, predictions in scored.items():
            metrics += evaluate(predictions, model_name, name, groups)
            saved.append(keep_predictions(predictions, model_name, name))
    if args.predictions_dir:
        write_predictions(saved, args.predictions_dir)

    params = dict(vars(args), task=TASK, features=" ".join(features), models=" ".join(models),
                  min_class_stations=MIN_CLASS_STATIONS, **set_sizes(train, sets))
    stds = feature_stds(train, features)
    coefficients = []
    for model_name, model in models.items():
        params.update(fit_summary(model, model_name))
        coefficients += linear_coefficients(model, features, stds, model_name)
    pooled_coefficients = list(coefficients)       # the per-class ones are too many to print
    for class_name, model in class_models.items():
        coefficients += linear_coefficients(model, class_features, stds,
                                            f"{BY_CLASS}[{class_name}]")
    params.update(run_info(spark, started))
    first = next(iter(models.values()))            # the medians are the same in every pooled model
    write_run(args.out_dir, add_skill(metrics), params, {
        "coefficients.csv": (["model", "feature", "coefficient", "train_std", "effect_per_std",
                              "std_error", "p_value"], coefficients),
        "imputation.csv": (["feature", "train_median", "train_null_share"],
                           imputation_table(first, train)),
        "climate_classes.csv": (["climate_class", "train_rows", "train_stations", "model",
                                 "train_r2_of_delta"], class_table),
        "climatology.csv": (["climate_class", "day_of_year", "sm_mean"],
                            climatology_table(climatology)),
    })
    seconds = perf_counter() - started
    spark.stop()

    # Printed last so the summary is the end of the log.
    print()
    print("=" * 100)
    print(f"Task {TASK} baselines   variant={args.variant}   features={args.features_dir}")
    print("=" * 100)
    sizes = set_sizes_text(params, ["train", *sets])
    print(f"Rows (stations): {sizes}")
    print(f"Features ({len(features)}): {' '.join(features)}")
    print_overall(metrics)
    print_breakdowns(metrics)
    print_effects(pooled_coefficients)
    if class_table:
        print()
        print(f"{BY_CLASS}: classes with {MIN_CLASS_STATIONS}+ training stations get their own model")
        for r in class_table:
            print(f"    {str(r['climate_class']):<8}{r['train_rows']:>9,} rows"
                  f"{r['train_stations']:>5} stations   {r['model']}")
    print_files(args.out_dir, args.predictions_dir, seconds)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
