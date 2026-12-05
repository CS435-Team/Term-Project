"""GRU step 5 (laptop, no Spark, no GPU): several trained GRU variants side by side.

    python jobs/compare.py DATA TABLES NAME=RUNS [NAME=RUNS ...] [--chosen NAME]
    python jobs/compare.py figure FIGURES REGION=TABLES [REGION=TABLES ...]

The first form scores one region. DATA is the rnn_daily/ export; each RUNS is a fetched run
folder (h<H>/gru_predictions_h<H>/). The variants are listed in the order given. Writes:
    TABLES/variants.csv        per variant, horizon and group: MAE, RMSE, R2, bias, skill vs
                               persistence with a 95% interval from resampling stations; plus
                               `label` (what the run changed from the default) and `chosen`
The second form draws the regions' tables together:
    FIGURES/variants_skill     skill per variant, one row of panels per region, one panel per
                               group, one mark per horizon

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
import numpy as np
import pandas as pd

from report import GROUPS, INK, MUTED, SEED, load_predictions, save, score, tidy, write_table
from sensitivity import DEFAULT_MEANS, describe

# Horizon is an ordered quantity: one hue (the GRU's), dark to light, a marker shape each,
# and a small step down the row so the three intervals do not sit on top of each other.
# Not blue or orange: in the team's figures those mean SNOTEL and USCRN.
HORIZON_STYLE = {1: ("#6b4a00", "o", 0.22), 3: ("#b8892b", "s", 0.0), 7: ("#dcc07a", "^", -0.22)}


def draw(tables, path):
    """tables: {region: variants.csv as a frame}. One row of panels per region."""
    first = next(iter(tables.values()))
    names = list(dict.fromkeys(first["variant"]))
    label = first.drop_duplicates("variant").set_index("variant")
    ticks = [str(label.loc[name, "label"]) + (" (chosen)" if label.loc[name, "chosen"] else "") for name in names]
    figure, axes = plt.subplots(len(tables), len(GROUPS), sharey=True, sharex=True, squeeze=False,
                                figsize=(3.3 * len(GROUPS) + 2.8, (0.62 * len(names) + 0.7) * len(tables) + 1.2))
    for r, (region, scores) in enumerate(tables.items()):
        for ax, (group, name) in zip(axes[r], GROUPS):
            for horizon, (colour, marker, step) in HORIZON_STYLE.items():
                part = scores[(scores["group"] == group) & (scores["horizon"] == horizon)].set_index("variant")
                ys = [len(names) - 1 - names.index(v) + step for v in part.index]
                ax.hlines(ys, 100 * part["skill_low"], 100 * part["skill_high"], color=colour, linewidth=1.6, alpha=0.7)
                ax.plot(100 * part["skill"], ys, linestyle="", marker=marker, markersize=8, color=colour,
                        markeredgecolor="white", markeredgewidth=1.5, label=f"{horizon}-day")
            ax.axvline(0, color=MUTED, linewidth=1)
            ax.set_xlim(-15, 50)                        # wider intervals run off the panel; see the table
            ax.set_yticks(range(len(names)), ticks[::-1])
            ax.set_ylim(-0.6, len(names) - 0.4)
            if r == 0:
                ax.set_title(name, fontsize=9.5, color=INK, loc="left")
            tidy(ax)
            ax.grid(axis="y", visible=False)
        axes[r][-1].annotate(region.replace("_", " ").title(), xy=(1.03, 0.5), xycoords="axes fraction",
                             rotation=270, va="center", ha="left", fontsize=9.5, color=INK)
    axes[-1][0].set_xlabel("MAE: % better than persistence", color=MUTED, fontsize=9)
    figure.legend(*axes[0][-1].get_legend_handles_labels(), loc="lower right", bbox_to_anchor=(0.99, -0.07),
                  ncols=3, frameon=False, fontsize=9, labelcolor=INK)    # beside the note, clear of the marks
    figure.suptitle("GRU variants: skill against persistence when the settings change", x=0.01, ha="left",
                    fontsize=12, color=INK)
    figure.text(0.01, -0.07, "Each row is one trained model, named by what it changes from the default. Marks: skill at "
                "1, 3 and 7 days; right of 0 = better than repeating the last known day.\nBars: 95% interval from "
                f"resampling stations, cut off at the panel edge.\nDefault: {DEFAULT_MEANS}.",
                fontsize=8, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "figure":
        parser = argparse.ArgumentParser(description="Draw the regions' variants.csv tables together.")
        parser.add_argument("figures")
        parser.add_argument("tables", nargs="+", help="REGION=TABLES")
        args = parser.parse_args(sys.argv[2:])
        pairs = [item.split("=", 1) for item in args.tables]
        draw({region: pd.read_csv(Path(folder) / "variants.csv") for region, folder in pairs},
             Path(args.figures) / "variants_skill")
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
