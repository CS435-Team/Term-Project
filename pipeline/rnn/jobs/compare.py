"""GRU step 5 (laptop, no Spark, no GPU): several trained GRU variants side by side.

    python jobs/compare.py DATA TABLES FIGURES NAME=RUNS [NAME=RUNS ...] [--region NAME]

DATA is the rnn_daily/ export; each RUNS is a fetched run folder (h<H>/gru_predictions_h<H>/).
The variants are listed in the order given. Writes:
    TABLES/variants.csv        per variant, horizon and group: MAE, RMSE, R2, bias, skill vs
                               persistence with a 95% interval from resampling stations
    FIGURES/variants_skill     skill per variant, one panel per group, one mark per horizon

Each variant is scored on its own rows. Variants with the same window length predict the
same rows, so they compare directly; the table's `n` column shows it.
"""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from report import GROUPS, INK, MUTED, SEED, load_predictions, save, score, tidy, write_table

# Horizon is an ordered quantity: one hue (the GRU's), dark to light, a marker shape each,
# and a small step down the row so the three intervals do not sit on top of each other.
# Not blue or orange: in the team's figures those mean SNOTEL and USCRN.
HORIZON_STYLE = {1: ("#6b4a00", "o", 0.22), 3: ("#b8892b", "s", 0.0), 7: ("#dcc07a", "^", -0.22)}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("data")
    parser.add_argument("tables")
    parser.add_argument("figures")
    parser.add_argument("variants", nargs="+", help="NAME=RUNS")
    parser.add_argument("--region", default="")
    args = parser.parse_args()

    rows, names = [], []
    for item in args.variants:
        name, folder = item.split("=", 1)
        names.append(name)
        for run in sorted(Path(folder).glob("h[0-9]*")):
            horizon = int(run.name[1:])
            if not (run / f"gru_predictions_h{horizon}").exists():
                continue
            table = load_predictions(run, args.data, horizon).rename(columns={"cell": "group"})
            random = np.random.default_rng(SEED)
            rows += [dict(variant=name, horizon=horizon, group=group,
                          **score(table[table["group"] == group], random))
                     for group, _ in GROUPS if (table["group"] == group).any()]
    if not rows:
        raise SystemExit("no predictions found in the run folders given")
    write_table(Path(args.tables) / "variants.csv", rows)
    scores = pd.DataFrame(rows)

    figure, axes = plt.subplots(1, len(GROUPS), figsize=(3.3 * len(GROUPS), 0.7 * len(names) + 1.8), sharey=True)
    for ax, (group, label) in zip(axes, GROUPS):
        for horizon, (colour, marker, step) in HORIZON_STYLE.items():
            part = scores[(scores["group"] == group) & (scores["horizon"] == horizon)].set_index("variant")
            ys = [len(names) - 1 - names.index(name) + step for name in part.index]
            ax.hlines(ys, 100 * part["skill_low"], 100 * part["skill_high"], color=colour, linewidth=1.6, alpha=0.7)
            ax.plot(100 * part["skill"], ys, linestyle="", marker=marker, markersize=8, color=colour,
                    markeredgecolor="white", markeredgewidth=1.5,
                    label=f"{horizon} day" + ("s" if horizon > 1 else ""))
        ax.axvline(0, color=INK, linewidth=1)
        ax.set_xlim(-15, 50)                        # wider intervals run off the panel; see the table
        ax.set_yticks(range(len(names)), names[::-1])
        ax.set_ylim(-0.6, len(names) - 0.4)
        ax.set_title(label, fontsize=9, color=INK, loc="left")
        tidy(ax)
        ax.grid(axis="y", visible=False)
    axes[0].set_xlabel("skill vs persistence (% lower MAE)", color=INK, fontsize=9)
    axes[-1].legend(loc="lower right", frameon=False, fontsize=9, labelcolor=INK)
    where = f"{args.region}: " if args.region else ""
    figure.suptitle(f"GRU variants, {where}skill by evaluation group", x=0.02, ha="left",
                    fontsize=12, color=INK, fontweight="bold")
    figure.text(0.02, -0.04, "Bars: 95% intervals from resampling stations, cut off at the panel edge.",
                fontsize=8.5, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, Path(args.figures) / "variants_skill")

    shown = scores.assign(skill=100 * scores["skill"])
    for metric in ("skill", "gru_rmse", "gru_r2", "gru_bias"):
        print(f"\n{metric}")
        print(shown.pivot_table(index="variant", columns=["group", "horizon"], values=metric, sort=False)
              .reindex(names).to_string(float_format="%.4f" if metric != "skill" else "%.1f"))


if __name__ == "__main__":
    main()
