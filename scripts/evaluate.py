"""Issue #11: final scores on the test data, with breakdowns and station bootstrap CIs.

Reads prediction tables (same columns as baselines.py writes: network, station, date, season,
climate_kg, cell, model, pred, sm_mean, horizon). Point it at the baselines output and at the
random forest's output from #10 (it must use the same columns).

Test cells: T1_future = known stations in 2026, T2_new_stations = unseen stations before 2026,
T3_both = unseen stations in 2026. (val is reported too, for reference.)

Run on albany from the repo folder:
    python scripts/evaluate.py results/eval results/h1/predictions results/h3/predictions \
        results/h7/predictions rf/h1/predictions ... [--main rf] [--ablation rf_no_static]
Writes into results/eval/:
    test_metrics.csv          per horizon, cell, model: n, MAE, RMSE, R2, skill, 95% CIs
    by_season.csv, by_climate.csv, by_network.csv, by_station.csv   the same scores split up
    hypotheses.txt            plain-language verdicts for the research questions
"""
import argparse
import csv
import os

import numpy as np
from pyspark.sql import SparkSession, functions as F

TARGET = "sm_mean"
BASE = "persistence"
B = 2000          # bootstrap resamples
SEED = 435


def write(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def fmt(x, d=5):
    return "" if x is None or (isinstance(x, float) and np.isnan(x)) else f"{x:.{d}f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir")
    ap.add_argument("predictions", nargs="+", help="one or more prediction folders")
    ap.add_argument("--main", default="rf", help="the model the research question is about")
    ap.add_argument("--ablation", default=None, help="same model without station attributes (RQ3)")
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    spark = SparkSession.builder.appName("evaluate").getOrCreate()
    cols = ["network", "station", "date", "season", "climate_kg", "cell", "model", "horizon", "pred", TARGET]
    preds = None
    for path in args.predictions:
        part = spark.read.parquet(path).select(*cols)
        preds = part if preds is None else preds.unionByName(part)

    # 1. Keep only rows that EVERY model predicted, so no model gets easier days.
    keys = ["horizon", "cell", "network", "station", "date"]
    preds = preds.dropDuplicates([*keys, "model", "pred"])
    if preds.groupBy(*keys, "model").count().filter(
        F.col("count") > 1
    ).limit(1).count():
        raise ValueError("Duplicate prediction keys for the same model")
    if preds.filter(
        F.col("pred").isNull() | F.isnan("pred")
        | (F.abs(F.col("pred")) == float("inf"))
        | F.col(TARGET).isNull() | F.isnan(TARGET)
        | (F.abs(F.col(TARGET)) == float("inf"))
    ).limit(1).count():
        raise ValueError("Missing or nonfinite predictions/targets")
    if preds.groupBy(*keys).agg(
        F.countDistinct(TARGET).alias("targets")
    ).filter(F.col("targets") != 1).limit(1).count():
        raise ValueError("Models disagree on the target for a prediction key")

    # Require the models available at each horizon, not across all horizons.
    expected = preds.groupBy("horizon").agg(
        F.countDistinct("model").alias("expected_models")
    )
    shared = (preds.groupBy(*keys)
              .agg(F.countDistinct("model").alias("k"))
              .join(expected, "horizon")
              .filter(F.col("k") == F.col("expected_models"))
              .select(*keys))
    if not shared.limit(1).count():
        raise ValueError("No shared prediction rows remain")
    preds = preds.join(shared, keys).withColumn("err", F.col("pred") - F.col(TARGET)).cache()

    # 2. One small table per station: error sums. Everything below is built from it,
    #    and it is small enough (stations x models x cells) to finish on the driver.
    per_station = (preds.groupBy("horizon", "cell", "model", "network", "station", "climate_kg")
                   .agg(F.count("*").alias("n"),
                        F.sum(F.abs("err")).alias("sae"),
                        F.sum(F.col("err") ** 2).alias("sse"),
                        F.sum(TARGET).alias("sy"),
                        F.sum(F.col(TARGET) ** 2).alias("syy"))
                   .collect())

    def group_scores(group_cols, out_name):
        rows = (preds.groupBy("horizon", "cell", *group_cols, "model")
                .agg(F.count("*").alias("n"),
                     F.avg(F.abs("err")).alias("mae"),
                     F.sqrt(F.avg(F.col("err") ** 2)).alias("rmse"),
                     F.sum(F.col("err") ** 2).alias("sse"),
                     F.variance(TARGET).alias("vy"))
                .orderBy("horizon", "cell", *group_cols, "mae").collect())
        base = {tuple(r[c] for c in ["horizon", "cell", *group_cols]): r.mae for r in rows if r.model == BASE}
        out = []
        for r in rows:
            key = tuple(r[c] for c in ["horizon", "cell", *group_cols])
            r2 = 1 - r.sse / (r.vy * (r.n - 1)) if r.vy and r.n > 1 else float("nan")
            skill = 1 - r.mae / base[key] if base.get(key) else float("nan")
            out.append([*key, r.model, r.n, fmt(r.mae), fmt(r.rmse), fmt(r2, 4), fmt(skill, 4)])
        write(f"{args.out_dir}/{out_name}", ["horizon", "cell", *group_cols, "model", "n", "mae", "rmse", "r2", "skill_vs_persistence"], out)

    group_scores(["season"], "by_season.csv")
    group_scores(["climate_kg"], "by_climate.csv")
    group_scores(["network"], "by_network.csv")
    group_scores(["network", "station"], "by_station.csv")

    # 3. Main table with 95% bootstrap intervals. We resample STATIONS (with replacement),
    #    not rows, because days from one station are not independent. The same resample
    #    is used for every model, so the skill interval is a fair paired comparison.
    rng = np.random.default_rng(SEED)
    table, summary = [], {}
    for h, cell in sorted({(r.horizon, r.cell) for r in per_station}):
        rows = [r for r in per_station if r.horizon == h and r.cell == cell]
        stations = sorted({(r.network, r.station) for r in rows})
        idx = {s: i for i, s in enumerate(stations)}
        models = sorted({r.model for r in rows})
        S = len(stations)
        arr = {m: np.zeros((S, 5)) for m in models}          # n, sae, sse, sy, syy per station
        for r in rows:
            arr[r.model][idx[(r.network, r.station)]] = [r.n, r.sae, r.sse, r.sy, r.syy]
        draws = rng.integers(0, S, size=(B, S))
        counts = np.stack([np.bincount(d, minlength=S) for d in draws])   # B x S weights

        def stats(a, w):
            n, sae, sse, sy, syy = (w @ a).T if w.ndim == 2 else w @ a
            mae, rmse = sae / n, np.sqrt(sse / n)
            r2 = 1 - sse / (syy - sy * sy / n)
            return mae, rmse, r2

        base_mae_b = stats(arr[BASE], counts)[0] if BASE in arr else None
        base_mae = stats(arr[BASE], np.ones(S))[0] if BASE in arr else None
        for m in models:
            mae, rmse, r2 = stats(arr[m], np.ones(S))
            mae_b = stats(arr[m], counts)[0]
            lo, hi = np.percentile(mae_b, [2.5, 97.5])
            if base_mae is not None:
                skill = 1 - mae / base_mae
                sk_lo, sk_hi = np.percentile(1 - mae_b / base_mae_b, [2.5, 97.5])
            else:
                skill = sk_lo = sk_hi = float("nan")
            summary[(h, cell, m)] = dict(mae=mae, lo=lo, hi=hi, skill=skill, sk_lo=sk_lo, sk_hi=sk_hi,
                                         mae_b=mae_b, stations=S)
            table.append([h, cell, m, S, int(arr[m][:, 0].sum()), fmt(mae), fmt(lo), fmt(hi),
                          fmt(rmse), fmt(r2, 4), fmt(skill, 4), fmt(sk_lo, 4), fmt(sk_hi, 4)])
    write(f"{args.out_dir}/test_metrics.csv",
          ["horizon", "cell", "model", "stations", "n", "mae", "mae_ci_lo", "mae_ci_hi",
           "rmse", "r2", "skill_vs_persistence", "skill_ci_lo", "skill_ci_hi"], table)

    # 4. Plain-language verdicts. "Supported" needs the whole 95% interval on the right side.
    lines = []
    lines.append(f"RQ1: does {args.main} beat persistence (lower MAE)? Supported if the skill interval is above 0.")
    for (h, cell, m), s in sorted(summary.items()):
        if m != args.main or cell == "val":
            continue
        verdict = "SUPPORTED" if s["sk_lo"] > 0 else ("REJECTED (worse)" if s["sk_hi"] < 0 else "NOT SUPPORTED (no clear difference)")
        lines.append(f"  {h}-day, {cell}: skill {s['skill']:.3f} [{s['sk_lo']:.3f}, {s['sk_hi']:.3f}] -> {verdict}")
    if args.ablation:
        lines.append(f"\nRQ3: do station attributes cut MAE by more than 10%? ({args.main} vs {args.ablation})")
        for (h, cell, m), s in sorted(summary.items()):
            other = summary.get((h, cell, args.ablation))
            if m != args.main or cell == "val" or other is None:
                continue
            gain_b = 1 - s["mae_b"] / other["mae_b"]
            gain = 1 - s["mae"] / other["mae"]
            lo, hi = np.percentile(gain_b, [2.5, 97.5])
            verdict = "SUPPORTED" if lo > 0.10 else ("NOT SUPPORTED" if hi < 0.10 else "UNCLEAR (interval crosses 10%)")
            lines.append(f"  {h}-day, {cell}: MAE cut {gain:.1%} [{lo:.1%}, {hi:.1%}] -> {verdict}")
    lines.append("\nRQ2 (scaling) comes from the runtime measurements in #13, not from this script.")
    text = "\n".join(lines)
    open(f"{args.out_dir}/hypotheses.txt", "w").write(text + "\n")
    print(text)
    spark.stop()


if __name__ == "__main__":
    main()
