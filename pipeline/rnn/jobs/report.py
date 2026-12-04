"""GRU step 4 (laptop, no Spark, no GPU): tables and figures from fetched GRU runs.

Needs to exist already:
    RUNS/h<H>/log.csv, summary.json, gru_predictions_h<H>/   from train.py and predict.py
    DATA                                                    the rnn_daily/ export (for persistence)

    python jobs/report.py RUNS DATA TABLES FIGURES [--compare EVAL/test_metrics.csv] [--region NAME]

Needs pandas, pyarrow and matplotlib. Writes, per horizon found in RUNS:
    TABLES/h<H>_by_group.csv     MAE, RMSE and skill vs persistence per evaluation group,
                                 with 95% intervals from resampling whole stations
    TABLES/h<H>_by_season.csv    the same split by season
    TABLES/h<H>_by_station.csv   one row per station and group
    FIGURES/h<H>_training_curve  validation MAE and training loss per epoch
    FIGURES/h<H>_skill_by_group  skill per group with intervals (and other models, if --compare)
    FIGURES/h<H>_by_station      GRU error against persistence error, one dot per station
    FIGURES/skill_by_horizon     all horizons together (when there is more than one)
    TABLES/by_group_all_horizons.csv
Figures are written as .png and .svg.

Persistence is the moisture H days before the target day, on the GRU's own rows. With
--compare, the other models' skills come from a scripts/evaluate.py table. Those were
scored on THEIR shared rows, not the GRU's; the figures say so. It is a guide until all
models are scored together.
"""
import argparse
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"          # same as the team's figure scripts
# Fixed colour and marker per model; the first three colours are the team's. Blue and
# orange stay unused: in the team's figures they mean SNOTEL and USCRN.
STYLE = {"gru": ("#9a6b00", "D", "GRU"), "huber": ("#00b894", "o", "Huber"),
         "rf": ("#ec4647", "s", "Random forest"), "linear": ("#6a4ce2", "^", "Linear")}
GROUPS = [("val", "Validation\nnew stations, before 2026"),
          ("T1_future", "Test\nknown stations, 2026"),
          ("T2_new_stations", "Test\nnew stations, before 2026"),
          ("T3_both", "Test\nnew stations, 2026")]
RESAMPLES, SEED = 2000, 435
STATION = ["network", "station"]


def load_predictions(run, data, horizon):
    """GRU predictions with the persistence prediction (moisture H days earlier) beside them."""
    predictions = pd.read_parquet(run / f"gru_predictions_h{horizon}")
    predictions["date"] = pd.to_datetime(predictions["date"])
    daily = pd.read_parquet(data)[[*STATION, "date", "sm_mean"]]
    daily["date"] = pd.to_datetime(daily["date"]) + pd.Timedelta(days=horizon)
    table = predictions.merge(daily.rename(columns={"sm_mean": "persistence"}), on=[*STATION, "date"], how="left")
    if table["persistence"].isna().any() or not np.isfinite(table["pred"]).all():
        raise SystemExit("a prediction or its anchor day is missing")
    table["gru_error"] = table["pred"] - table["sm_mean"]
    table["persistence_error"] = table["persistence"] - table["sm_mean"]
    return table


def score(rows, random):
    """One line of scores. The interval resamples whole stations: days from one station
    resemble each other, so they are not independent evidence."""
    per_station = (rows.assign(gru=rows["gru_error"].abs(), persistence=rows["persistence_error"].abs())
                   .groupby(STATION)[["gru", "persistence"]].sum().to_numpy())
    draws = random.integers(0, len(per_station), size=(RESAMPLES, len(per_station)))
    resampled = per_station[draws].sum(axis=1)
    # A draw can land only on stations where persistence made no error (a few winter days
    # with a constant reading). Skill is undefined there, so those draws are left out.
    defined = resampled[:, 1] > 0
    low, high = (np.percentile(1 - resampled[defined, 0] / resampled[defined, 1], [2.5, 97.5])
                 if defined.any() else (float("nan"), float("nan")))
    gru_mae, persistence_mae = rows["gru_error"].abs().mean(), rows["persistence_error"].abs().mean()
    # R2 = 1 - (squared error) / (squared distance of the truth from its average over these
    # rows), as in scripts/evaluate.py. Undefined if the truth never moves.
    spread = ((rows["sm_mean"] - rows["sm_mean"].mean()) ** 2).sum()

    def r2(errors):
        return 1 - (errors ** 2).sum() / spread if spread > 0 else float("nan")

    return dict(stations=len(per_station), n=len(rows),
                gru_mae=gru_mae, persistence_mae=persistence_mae,
                gru_rmse=np.sqrt((rows["gru_error"] ** 2).mean()),
                persistence_rmse=np.sqrt((rows["persistence_error"] ** 2).mean()),
                gru_r2=r2(rows["gru_error"]), persistence_r2=r2(rows["persistence_error"]),
                gru_bias=rows["gru_error"].mean(),
                skill=1 - gru_mae / persistence_mae, skill_low=low, skill_high=high)


def write_table(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(rows[0].keys())
        for row in rows:
            writer.writerow([f"{v:.5f}" if isinstance(v, float) else v for v in row.values()])


def tidy(ax):
    ax.grid(axis="both", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=9, length=0)


def save(figure, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    for extension in ("png", "svg"):
        figure.savefig(path.with_suffix(f".{extension}"), dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(figure)


def draw_training_curve(run, summary, title, path):
    log = pd.read_csv(run / "log.csv")
    colour = STYLE["gru"][0]
    figure, (top, bottom) = plt.subplots(2, 1, figsize=(7.2, 5.4), sharex=True, height_ratios=[3, 2])

    top.plot(log["epoch"], log["val_mae"], color=colour, linewidth=2, marker="o", markersize=4)
    persistence = summary["persistence_val_mae"]
    top.axhline(persistence, color=MUTED, linewidth=1.2, linestyle=(0, (4, 3)))
    top.annotate(f"persistence {persistence:.5f}", (log["epoch"].max(), persistence), xytext=(0, 5),
                 textcoords="offset points", ha="right", fontsize=9, color=MUTED)
    best = log.loc[log["val_mae"].idxmin()]
    top.plot(best["epoch"], best["val_mae"], marker="o", markersize=10, markerfacecolor="white",
             markeredgecolor=colour, markeredgewidth=2)
    top.annotate(f"kept: epoch {int(best['epoch'])}, {best['val_mae']:.5f}", (best["epoch"], best["val_mae"]),
                 xytext=(0, -16), textcoords="offset points", ha="center", fontsize=9, color=INK)
    top.set_ylabel("validation MAE (m³/m³)", color=INK, fontsize=10)
    top.set_ylim(min(log["val_mae"].min(), persistence) * 0.94, max(log["val_mae"].max(), persistence) * 1.05)

    bottom.plot(log["epoch"], log["train_loss"], color=colour, linewidth=2, marker="o", markersize=4)
    bottom.set_ylabel(f"training loss ({summary['loss']},\nnormalized change)", color=INK, fontsize=10)
    bottom.set_xlabel("epoch", color=INK, fontsize=10)
    for ax in (top, bottom):
        tidy(ax)
    figure.suptitle(title, x=0.02, ha="left", fontsize=12, color=INK, fontweight="bold")
    top.set_title("Training loss keeps falling; validation error levels off, so training stops",
                  loc="left", fontsize=9.5, color=MUTED)
    figure.tight_layout()
    save(figure, path)


def draw_skill_by_group(by_group, others, horizon, title, path):
    """Dots with 95% intervals; one block of rows per evaluation group."""
    models = ["gru"] + [m for m in ("huber", "rf", "linear") if any(key[1] == m for key in others)]
    figure, ax = plt.subplots(figsize=(7.6, 1.1 + 1.25 * len(GROUPS)))
    step = 0.8 / max(len(models), 1)
    for g, (group, _) in enumerate(GROUPS):
        for m, model in enumerate(models):
            if model == "gru":
                row = next((r for r in by_group if r["group"] == group), None)
                values = (row["skill"], row["skill_low"], row["skill_high"]) if row else None
            else:
                values = others.get((group, model))
            if values is None:
                continue
            skill, low, high = (100 * v for v in values)
            y = g + (m - (len(models) - 1) / 2) * step
            colour, marker, label = STYLE[model]
            ax.plot([low, high], [y, y], color=colour, linewidth=2, solid_capstyle="round")
            ax.plot(skill, y, marker=marker, markersize=8, color=colour, markeredgecolor="white",
                    markeredgewidth=1.5, linestyle="none", label=label if g == 0 else None)
            if model == "gru":
                ax.annotate(f"{skill:+.1f}%", (high, y), xytext=(6, 0), textcoords="offset points",
                            va="center", fontsize=9, color=INK)
    ax.axvline(0, color=INK, linewidth=1)
    ax.set_yticks(range(len(GROUPS)), [label for _, label in GROUPS], fontsize=9, color=INK)
    ax.invert_yaxis()
    ax.set_xlabel("skill vs persistence (% lower MAE); right of zero is better", color=INK, fontsize=10)
    tidy(ax)
    ax.grid(axis="y", visible=False)
    if len(models) > 1:
        ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=len(models), frameon=False,
                  fontsize=9, labelcolor=INK, handletextpad=0.3, columnspacing=1.4)
    figure.suptitle(title, x=0.02, y=1.0, ha="left", fontsize=12, color=INK, fontweight="bold")
    note = ("Lines: 95% intervals from resampling stations."
            + (" Other models: scored on their own shared rows, not the GRU's." if len(models) > 1 else ""))
    figure.text(0.02, -0.02, note, fontsize=8.5, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


def draw_by_station(by_station, title, path):
    """One dot per station: GRU error against persistence error. Below the line, GRU wins."""
    colour = STYLE["gru"][0]
    figure, axes = plt.subplots(1, len(GROUPS), figsize=(3.1 * len(GROUPS), 3.6), sharex=True, sharey=True)
    limit = 1.08 * max(max(r["gru_mae"], r["persistence_mae"]) for r in by_station)
    for ax, (group, label) in zip(axes, GROUPS):
        rows = [r for r in by_station if r["group"] == group]
        ax.plot([0, limit], [0, limit], color=MUTED, linewidth=1, linestyle=(0, (4, 3)))
        ax.plot([r["persistence_mae"] for r in rows], [r["gru_mae"] for r in rows], linestyle="none",
                marker="o", markersize=8, color=colour, markeredgecolor="white", markeredgewidth=1.5, alpha=0.9)
        better = sum(r["gru_mae"] < r["persistence_mae"] for r in rows)
        ax.set_title(f"{label}\nGRU better at {better} of {len(rows)} stations", fontsize=9, color=INK, loc="left")
        ax.set_xlim(0, limit), ax.set_ylim(0, limit)
        ax.set_aspect("equal")
        ax.set_xlabel("persistence MAE", color=INK, fontsize=9)
        tidy(ax)
    axes[0].set_ylabel("GRU MAE (m³/m³)", color=INK, fontsize=9)
    axes[0].annotate("equal error", (limit * 0.62, limit * 0.62), xytext=(4, -12), textcoords="offset points",
                     fontsize=8, color=MUTED, rotation=45)
    figure.suptitle(title, x=0.02, ha="left", fontsize=12, color=INK, fontweight="bold")
    figure.tight_layout()
    save(figure, path)


def draw_skill_by_horizon(all_groups, others_by_horizon, title, path):
    """Skill against the horizon, one panel per evaluation group, 95% intervals as bars."""
    horizons = sorted({row["horizon"] for row in all_groups})
    models = ["gru"] + [m for m in ("huber", "rf", "linear")
                        if any(key[1] == m for others in others_by_horizon.values() for key in others)]
    figure, axes = plt.subplots(1, len(GROUPS), figsize=(3.3 * len(GROUPS), 3.9), sharey=True)
    nudge = 0.09
    for ax, (group, label) in zip(axes, GROUPS):
        for m, model in enumerate(models):
            xs, ys, lows, highs = [], [], [], []
            for i, horizon in enumerate(horizons):
                if model == "gru":
                    row = next((r for r in all_groups if r["horizon"] == horizon and r["group"] == group), None)
                    values = (row["skill"], row["skill_low"], row["skill_high"]) if row else None
                else:
                    values = others_by_horizon[horizon].get((group, model))
                if values is None:
                    continue
                xs.append(i + (m - (len(models) - 1) / 2) * nudge)
                ys.append(100 * values[0]), lows.append(100 * values[1]), highs.append(100 * values[2])
            colour, marker, name = STYLE[model]
            ax.vlines(xs, lows, highs, color=colour, linewidth=1.6, alpha=0.75)
            ax.plot(xs, ys, color=colour, linewidth=2, marker=marker, markersize=8,
                    markeredgecolor="white", markeredgewidth=1.5, label=name)
        ax.axhline(0, color=INK, linewidth=1)
        ax.set_xticks(range(len(horizons)), [f"{h} day" + ("s" if h > 1 else "") for h in horizons])
        ax.set_title(label, fontsize=9, color=INK, loc="left")
        ax.set_ylim(-25, 40)                        # wider intervals run off the panel; see the tables
        tidy(ax)
        ax.grid(axis="x", visible=False)
    axes[0].set_ylabel("skill vs persistence (% lower MAE)", color=INK, fontsize=9)
    axes[0].legend(loc="lower left", frameon=False, fontsize=9, labelcolor=INK)
    figure.suptitle(title, x=0.02, ha="left", fontsize=12, color=INK, fontweight="bold")
    figure.text(0.02, -0.03, "Bars: 95% intervals from resampling stations, cut off at the panel edge. "
                "Other models: scored on their own shared rows, not the GRU's.", fontsize=8.5, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


def read_other_models(path, horizon):
    """{(group, model): (skill, low, high)} from a scripts/evaluate.py test_metrics.csv."""
    others = {}
    if path:
        for row in csv.DictReader(open(path)):
            if int(row["horizon"]) == horizon and row["model"] in STYLE:
                others[(row["cell"], row["model"])] = tuple(
                    float(row[c] or "nan")       # a model without intervals has blanks there
                    for c in ("skill_vs_persistence", "skill_ci_lo", "skill_ci_hi"))
    return others


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("runs")
    parser.add_argument("data")
    parser.add_argument("tables")
    parser.add_argument("figures")
    parser.add_argument("--compare", help="a scripts/evaluate.py test_metrics.csv with the other models")
    parser.add_argument("--region", default="", help="name for the figure titles")
    args = parser.parse_args()
    runs, tables, figures = Path(args.runs), Path(args.tables), Path(args.figures)

    all_groups, others_by_horizon = [], {}
    for run in sorted(runs.glob("h[0-9]*")):
        horizon = int(run.name[1:])
        if not (run / f"gru_predictions_h{horizon}").exists():
            continue
        summary = json.loads((run / "summary.json").read_text())
        table = load_predictions(run, args.data, horizon).rename(columns={"cell": "group"})
        random = np.random.default_rng(SEED)
        where = f"{args.region}, " if args.region else ""
        title = f"GRU, {where}{horizon}-day forecast"

        by_group = [dict(horizon=horizon, group=group, **score(table[table["group"] == group], random))
                    for group, _ in GROUPS if (table["group"] == group).any()]
        by_season = [dict(horizon=horizon, group=group, season=season, **score(rows, random))
                     for (group, season), rows in table.groupby(["group", "season"])]
        by_station = []
        for (group, network, station), rows in table.groupby(["group", *STATION]):
            gru_mae, persistence_mae = rows["gru_error"].abs().mean(), rows["persistence_error"].abs().mean()
            by_station.append(dict(horizon=horizon, group=group, network=network, station=station, n=len(rows),
                                   gru_mae=gru_mae, persistence_mae=persistence_mae,
                                   skill=1 - gru_mae / persistence_mae if persistence_mae > 0 else float("nan")))
        all_groups += by_group
        others_by_horizon[horizon] = read_other_models(args.compare, horizon)
        write_table(tables / f"h{horizon}_by_group.csv", by_group)
        write_table(tables / f"h{horizon}_by_season.csv", by_season)
        write_table(tables / f"h{horizon}_by_station.csv", by_station)

        draw_training_curve(run, summary, title, figures / f"h{horizon}_training_curve")
        draw_skill_by_group(by_group, read_other_models(args.compare, horizon), horizon,
                            title + ": skill by evaluation group", figures / f"h{horizon}_skill_by_group")
        draw_by_station(by_station, title + ": each station's error", figures / f"h{horizon}_by_station")
        print(f"h{horizon}:")
        print(pd.DataFrame(by_group).drop(columns="horizon").to_string(index=False, float_format="%.5f"))
    if len(others_by_horizon) > 1:
        where = f"{args.region}: " if args.region else ""
        draw_skill_by_horizon(all_groups, others_by_horizon, f"GRU, {where}skill by horizon",
                              figures / "skill_by_horizon")
        write_table(tables / "by_group_all_horizons.csv", all_groups)


if __name__ == "__main__":
    main()
