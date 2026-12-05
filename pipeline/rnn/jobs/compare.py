"""GRU step 5 (laptop, no Spark, no GPU): several trained GRU variants side by side.

    python jobs/compare.py DATA TABLES NAME=RUNS [NAME=RUNS ...] [--chosen NAME]
    python jobs/compare.py figure FIGURES REGION=TABLES [REGION=TABLES ...] [--top 3]

The first form scores one region. DATA is the rnn_daily/ export; each RUNS is a fetched run
folder (h<H>/gru_predictions_h<H>/). The variants are listed in the order given. Writes:
    TABLES/variants.csv        per variant, horizon and group: MAE, RMSE, R2, bias, skill vs
                               persistence with a 95% interval from resampling stations; plus
                               `label` (what the run changed from the default) and `chosen`
The second form draws the regions' tables together:
    FIGURES/variants_skill     skill per variant on the three test groups, one panel per region:
                               colour = test group, marker = horizon

Each variant is scored on its own rows. Variants with the same window length predict the
same rows, so they compare directly; the table's `n` column shows it.
"""
import argparse
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import numpy as np
import pandas as pd

from report import GRID, GROUPS, INK, MUTED, SEED, load_predictions, save, score, tidy, write_table
from sensitivity import DEFAULT_LABEL, DEFAULT_MEANS, describe

# One panel per region. Colour is the test group, the marker's shape is the horizon. Each
# variant gets one line per test group, top to bottom in this order, so the group can be read
# from position as well as colour. The three colours differ in lightness as well as hue and were
# checked for colour-blind separation (worst pair ΔE 11 under protanopia, deuteranopia and
# tritanopia). No blue or orange: SNOTEL and USCRN in the team's figures.
GRU = "#9a6b00"
TEST_GROUPS = [("T1_future", "known stations, 2026", "#117733", 0.27),
               ("T2_new_stations", "new stations, before 2026", "#b88a00", 0.0),
               ("T3_both", "new stations, 2026", "#e0559f", -0.27)]
HORIZON_MARKER = {1: "o", 3: "s", 7: "^"}


def best_variants(tables, top):
    """The `top` variants with the highest validation skill (mean over horizons and regions),
    in the order they were given, plus the default and the chosen one."""
    everything = pd.concat(tables.values())
    names = list(dict.fromkeys(everything["variant"]))
    kept = everything.drop_duplicates("variant").set_index("variant")
    always = [name for name in names if kept.loc[name, "label"] == DEFAULT_LABEL or kept.loc[name, "chosen"]]
    ranked = (everything[(everything["group"] == "val") & ~everything["variant"].isin(
        [name for name in always if not kept.loc[name, "chosen"]])]
        .groupby("variant")["skill"].mean().sort_values(ascending=False))
    best = set(ranked.index[:top]) | set(always)
    return [name for name in names if name in best]


def draw(tables, path, top=0):
    """tables: {region: variants.csv as a frame}. One panel per region, the test groups together."""
    first = next(iter(tables.values()))
    every = list(dict.fromkeys(first["variant"]))
    names = best_variants(tables, top) if top else every
    label = first.drop_duplicates("variant").set_index("variant")
    ticks = [str(label.loc[name, "label"]) + (" (chosen)" if label.loc[name, "chosen"] else "") for name in names]
    figure, axes = plt.subplots(1, len(tables), sharey=True, sharex=True, squeeze=False,
                                figsize=(4.3 * len(tables) + 3.4, 0.82 * len(names) + 1.5))
    for ax, (region, scores) in zip(axes[0], tables.items()):
        for group, _, colour, step in TEST_GROUPS:
            for horizon, marker in HORIZON_MARKER.items():
                part = scores[(scores["group"] == group) & (scores["horizon"] == horizon)
                              & scores["variant"].isin(names)].set_index("variant")
                ys = [len(names) - 1 - names.index(v) + step for v in part.index]
                ax.hlines(ys, 100 * part["skill_low"], 100 * part["skill_high"], color=colour, linewidth=1.3, alpha=0.45)
                ax.scatter(100 * part["skill"], ys, marker=marker, s=44, color=colour, edgecolor="white",
                           linewidth=1.0, zorder=3)
        for y in range(1, len(names)):
            ax.axhline(y - 0.5, color=GRID, linewidth=0.8)      # a rule between the variants
        ax.axvline(0, color=MUTED, linewidth=1)
        ax.set_xlim(-15, 50)                        # wider intervals run off the panel; see the table
        ax.set_yticks(range(len(names)), ticks[::-1])
        ax.set_ylim(-0.5, len(names) - 0.5)
        ax.set_title(region.replace("_", " ").title(), fontsize=9.5, color=INK, loc="left")
        ax.set_xlabel("MAE: % better than persistence", color=MUTED, fontsize=9)
        tidy(ax)
        ax.grid(axis="y", visible=False)
    for tick, name in zip(axes[0][0].get_yticklabels(), names[::-1]):
        if label.loc[name, "chosen"]:
            tick.set_color(GRU)
            tick.set_fontweight("bold")
    groups = [Line2D([], [], color=colour, linewidth=2.2, label=name) for _, name, colour, _ in TEST_GROUPS]
    shapes = [Line2D([], [], linestyle="", marker=marker, markersize=7, color=MUTED, label=f"{horizon}-day")
              for horizon, marker in HORIZON_MARKER.items()]
    shown = "" if len(names) == len(every) else f" Shown: the default and the {len(names) - 1} best on validation."
    figure.suptitle("GRU variants on the test groups: skill against persistence", x=0.01, ha="left",
                    fontsize=12, color=INK)
    figure.tight_layout()
    figure.legend(handles=groups + shapes, loc="upper left", bbox_to_anchor=(0.01, 0.0), ncols=6, frameon=False,
                  fontsize=9, labelcolor=INK, handletextpad=0.5, columnspacing=1.4)
    figure.text(0.01, -0.09, "Each row is one trained model, named by its settings. All use 64 hidden units, a 30-day "
                "window and no weight decay. Within a row the test groups run top to bottom in the legend's order.\nRight of 0 = better than repeating the last known day. Bars: 95% "
                "interval from resampling stations, cut off at the panel edge."
                f"{shown}", fontsize=8, color=MUTED, ha="left", va="top")
    save(figure, path)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "figure":
        parser = argparse.ArgumentParser(description="Draw the regions' variants.csv tables together.")
        parser.add_argument("figures")
        parser.add_argument("tables", nargs="+", help="REGION=TABLES")
        parser.add_argument("--top", type=int, default=0,
                            help="show only the default and the N variants with the best validation skill")
        args = parser.parse_args(sys.argv[2:])
        pairs = [item.split("=", 1) for item in args.tables]
        draw({region: pd.read_csv(Path(folder) / "variants.csv") for region, folder in pairs},
             Path(args.figures) / "variants_skill", args.top)
        return
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("data")
    parser.add_argument("tables")
    parser.add_argument("variants", nargs="+", help="NAME=RUNS")
    parser.add_argument("--chosen", default="", help="NAME of the variant to mark as chosen")
    args = parser.parse_args()

    rows, names = [], []
    for item in args.variants:
        name, folder = item.split("=", 1)
        names.append(name)
        for run in sorted(Path(folder).glob("h[0-9]*")):
            horizon = int(run.name[1:])
            if not (run / f"gru_predictions_h{horizon}").exists():
                continue
            label = describe(json.loads((run / "summary.json").read_text())) if (run / "summary.json").exists() else name
            table = load_predictions(run, args.data, horizon).rename(columns={"cell": "group"})
            random = np.random.default_rng(SEED)
            rows += [dict(variant=name, label=label, chosen=int(name == args.chosen), horizon=horizon, group=group,
                          **score(table[table["group"] == group], random))
                     for group, _ in GROUPS if (table["group"] == group).any()]
    if not rows:
        raise SystemExit("no predictions found in the run folders given")
    write_table(Path(args.tables) / "variants.csv", rows)
    scores = pd.DataFrame(rows)

    shown = scores.assign(skill=100 * scores["skill"])
    for metric in ("skill", "gru_rmse", "gru_r2", "gru_bias"):
        print(f"\n{metric}")
        print(shown.pivot_table(index="variant", columns=["group", "horizon"], values=metric, sort=False)
              .reindex(names).to_string(float_format="%.4f" if metric != "skill" else "%.1f"))


if __name__ == "__main__":
    main()
