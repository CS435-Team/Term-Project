"""Issue #11: draw the scores that scripts/evaluate.py wrote. No Spark, no new numbers.

evaluate.py (Spark) is the only place scores are computed: rows every model predicted,
MAE / RMSE / R2, skill vs persistence, 95% intervals from resampling stations.
This script only reads its test_metrics.csv and lays it out.

Run from the repo folder (needs matplotlib):
    python scripts/evaluate_figures.py results/eval_v2_huber figures/eval_v2_huber
The second argument names the figure folder, so a later round of models (say with the
random forest added) can go to its own folder and leave this one as it was.
Writes into that folder:
    skill_by_horizon.png/.svg   skill vs persistence against the horizon,
                                one panel per evaluation group, 95% intervals
    skill_by_horizon.csv        the plotted numbers
    summary.md                  the same scores as report tables
Nothing is written into results/eval: that folder holds only what evaluate.py made.
"""
import csv
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

EVAL_DIR = sys.argv[1] if len(sys.argv) > 1 else "results/eval"
OUT = sys.argv[2] if len(sys.argv) > 2 else "figures/eval"
BASE = "persistence"
INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"      # same as scripts/eda_daily.py
# Fixed colour per model. Blue and orange are left alone: in the team's other figures
# they mean SNOTEL and USCRN.
MODEL_COLORS = {"linear": "#6a4ce2", "huber": "#00b894", "rf": "#ec4647", "rf_no_static": "#ee7fac"}
# Climatology is several times worse than persistence: it would flatten every panel,
# so it is kept in the tables and left out of the figure.
NOT_DRAWN = (BASE, "climatology")
CELLS = [("val", "Validation: new stations, before 2026"),
         ("T1_future", "Test: known stations, 2026"),
         ("T2_new_stations", "Test: new stations, before 2026"),
         ("T3_both", "Test: new stations, 2026")]

# 1. Read evaluate.py's main table.
with open(f"{EVAL_DIR}/test_metrics.csv", newline="") as f:
    rows = list(csv.DictReader(f))
horizons = sorted({int(r["horizon"]) for r in rows})
cells = [(c, name) for c, name in CELLS if any(r["cell"] == c for r in rows)]
models = sorted({r["model"] for r in rows},
                key=lambda m: ([BASE, "climatology", "linear", "huber"].index(m)
                               if m in (BASE, "climatology", "linear", "huber") else 9, m))
at = {(int(r["horizon"]), r["cell"], r["model"]): r for r in rows}
drawn = [m for m in models if m not in NOT_DRAWN]
print("horizons:", horizons, " groups:", [c for c, _ in cells], " models:", models)


def tidy(ax):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, length=0, labelsize=9)
    ax.set_axisbelow(True)


def pct(text):
    return 100 * float(text)


# 2. Figure: skill against horizon, one panel per evaluation group.
os.makedirs(OUT, exist_ok=True)
fig, axes = plt.subplots(1, len(cells), figsize=(3.3 * len(cells) + 0.6, 3.9), sharey=True, squeeze=False)
plotted = []
xs = list(range(len(horizons)))                 # evenly spaced: 1, 3, 7 are labels, not a scale
for ax, (cell, name) in zip(axes[0], cells):
    ax.axhline(0, color=MUTED, linewidth=1)
    for i, model in enumerate(drawn):
        nudge = (i - (len(drawn) - 1) / 2) * 0.09     # side by side, so intervals stay readable
        px, py, lo, hi = [], [], [], []
        for x, h in zip(xs, horizons):
            r = at.get((h, cell, model))
            if r is None or r["skill_vs_persistence"] == "":
                continue
            px.append(x + nudge)
            py.append(pct(r["skill_vs_persistence"]))
            lo.append(py[-1] - pct(r["skill_ci_lo"]))
            hi.append(pct(r["skill_ci_hi"]) - py[-1])
            plotted.append([cell, h, model, r["stations"], r["n"], f"{py[-1]:.2f}",
                            f"{pct(r['skill_ci_lo']):.2f}", f"{pct(r['skill_ci_hi']):.2f}"])
        if px:
            color = MODEL_COLORS.get(model, INK)
            ax.errorbar(px, py, yerr=[lo, hi], color=color, linewidth=2, marker="o", markersize=6,
                        capsize=3, elinewidth=1.2, label=model)
    stations = {r["stations"] for r in rows if r["cell"] == cell}
    ax.set_title(f"{name}\n{'/'.join(sorted(stations))} stations", color=INK, fontsize=9.5, loc="left")
    ax.set_xticks(xs, [f"{h}-day" for h in horizons])
    ax.set_xlim(-0.5, len(horizons) - 0.5)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    tidy(ax)
axes[0][0].set_ylabel("MAE: % better than persistence", color=MUTED, fontsize=9)
axes[0][0].legend(frameon=False, fontsize=9, labelcolor=INK, loc="best")
fig.suptitle("Skill against persistence by forecast horizon, soil moisture at 5 cm",
             color=INK, fontsize=12, x=0.01, ha="left")
fig.text(0.01, -0.02, "Bars: 95% interval from resampling stations (scripts/evaluate.py). "
         "Above 0 = better than repeating the last known day. Climatology is off the scale; see the tables.",
         color=MUTED, fontsize=8)
fig.tight_layout()
fig.savefig(f"{OUT}/skill_by_horizon.png", dpi=300, bbox_inches="tight")
fig.savefig(f"{OUT}/skill_by_horizon.svg", bbox_inches="tight")
with open(f"{OUT}/skill_by_horizon.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["cell", "horizon", "model", "stations", "n", "skill_pct", "skill_ci_lo_pct", "skill_ci_hi_pct"])
    w.writerows(plotted)
print("wrote", f"{OUT}/skill_by_horizon.png, .svg, .csv")

# 3. The same scores as report tables: one table per evaluation group.
lines = ["# Evaluation summary", "",
         "Made by `scripts/evaluate_figures.py` from `test_metrics.csv` (`scripts/evaluate.py`).",
         "MAE in m3/m3 with its 95% interval; skill = 1 - MAE / persistence MAE, with its 95% interval.",
         "Intervals come from resampling stations. Only rows every model predicted are scored.", ""]
for cell, name in cells:
    lines += [f"## {name}", "",
              "| Model | " + " | ".join(f"{h}-day MAE | {h}-day skill" for h in horizons) + " |",
              "|---|" + "---:|---:|" * len(horizons)]
    for model in models:
        parts = []
        for h in horizons:
            r = at.get((h, cell, model))
            if r is None:
                parts += ["", ""]
                continue
            parts.append(f"{float(r['mae']):.5f} [{float(r['mae_ci_lo']):.5f}, {float(r['mae_ci_hi']):.5f}]")
            parts.append("" if model == BASE or r["skill_vs_persistence"] == "" else
                         f"{pct(r['skill_vs_persistence']):+.1f}% "
                         f"[{pct(r['skill_ci_lo']):+.1f}, {pct(r['skill_ci_hi']):+.1f}]")
        lines.append(f"| {model} | " + " | ".join(parts) + " |")
    sizes = ", ".join(f"{h}-day {int(at[(h, cell, BASE)]['n']):,}" for h in horizons if (h, cell, BASE) in at)
    lines += ["", f"Rows scored: {sizes}.", ""]
with open(f"{OUT}/summary.md", "w") as f:
    f.write("\n".join(lines))
print("wrote", f"{OUT}/summary.md")
