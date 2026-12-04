"""Issue #9: one table and one figure that put the baselines side by side across horizons.

A quick local look, validation only. No Spark and no new scoring: it lays out the
val_metrics.csv that scripts/baselines.py wrote. The team's full scoring (shared rows,
station-bootstrap intervals, test groups, breakdowns) is scripts/evaluate.py, drawn by
scripts/evaluate_figures.py.

Reads, for each horizon that has been run:
    RESULTS_DIR/h1/val_metrics.csv   (and h3/, h7/), plus linear_grid.csv and huber_grid.csv
A horizon without a val_metrics.csv is skipped and named in the output.

Run from the repo folder (needs matplotlib):
    python scripts/baselines_report.py results --out results/eval_v2_huber --figures figures/eval_v2_huber
Writes:
    <out>/baselines_summary.csv                 horizon, model, n, MAE, RMSE, R2, skill vs persistence
    <out>/baselines_summary.md                  the same as report tables, plus the chosen settings
    <figures>/baselines_by_horizon.png/.svg     MAE and skill against the horizon
Defaults: --out is RESULTS_DIR, --figures is figures/baselines.

Skill = 1 - error / persistence's error on the same rows. 0 = no better than persistence,
positive = better. Validation rows only: nothing here touches the test sets.
"""
import argparse
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HORIZONS = (1, 3, 7)
BASE = "persistence"
ORDER = ["persistence", "climatology", "linear", "huber"]     # table order; others follow
INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
# Same ink, grid and tidy style as scripts/eda_daily.py and audit/audit_figures.py.
# Fixed colour per model. Persistence is the reference line, so it gets the neutral grey.
# Blue and orange are NOT used: in the team's other figures they mean SNOTEL and USCRN.
COLORS = {"persistence": MUTED, "linear": "#6a4ce2", "huber": "#00b894", "climatology": "#f2a600"}
# Climatology's error is about ten times the others': it would flatten the MAE panel,
# so it is left out of the figure and kept in the tables.
NOT_DRAWN = ("climatology",)


def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def load(results_dir):
    """rows: one dict per horizon and model, with skill added. missing: horizons not run."""
    rows, missing = [], []
    for h in HORIZONS:
        path = results_dir / f"h{h}" / "val_metrics.csv"
        if not path.exists():
            missing.append(h)
            continue
        found = {r["model"]: r for r in read(path)}
        base = found.get(BASE)
        for model in sorted(found, key=lambda m: (ORDER.index(m) if m in ORDER else len(ORDER), m)):
            r = found[model]
            mae, rmse = float(r["mae"]), float(r["rmse"])
            rows.append(dict(
                horizon=h, model=model, n=int(r["n"]), mae=mae, rmse=rmse, r2=float(r["r2"]),
                skill_mae=1 - mae / float(base["mae"]) if base else None,
                skill_rmse=1 - rmse / float(base["rmse"]) if base else None))
    return rows, missing


def chosen_settings(results_dir):
    """The grid row marked chosen, per horizon and model. Columns differ by model."""
    out = []
    for h in HORIZONS:
        for model in ("linear", "huber"):
            path = results_dir / f"h{h}" / f"{model}_grid.csv"
            if not path.exists():
                continue
            for r in read(path):
                if r.get("chosen") == "1":
                    setting = ", ".join(f"{k}={v}" for k, v in r.items()
                                        if k not in ("val_mae", "iterations", "chosen"))
                    out.append((h, model, setting, r.get("iterations", "")))
    return out


def pct(x):
    return "" if x is None else f"{100 * x:+.1f}%"


def write_csv(rows, path):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["horizon", "model", "n", "mae", "rmse", "r2", "skill_mae", "skill_rmse"])
        for r in rows:
            w.writerow([r["horizon"], r["model"], r["n"], f"{r['mae']:.5f}", f"{r['rmse']:.5f}",
                        f"{r['r2']:.4f}",
                        "" if r["skill_mae"] is None else f"{r['skill_mae']:.4f}",
                        "" if r["skill_rmse"] is None else f"{r['skill_rmse']:.4f}"])


def write_markdown(rows, settings, missing, path):
    horizons = sorted({r["horizon"] for r in rows})
    models = list(dict.fromkeys(r["model"] for r in rows))
    cell = {(r["horizon"], r["model"]): r for r in rows}
    lines = ["# Baselines across horizons (validation)", "",
             "Made by `scripts/baselines_report.py`. Validation stations, targets before 2025-12-25.",
             "Skill = 1 - error / persistence error on the same rows.", ""]
    if missing:
        lines += [f"Not run yet: horizon {', '.join(str(h) for h in missing)}.", ""]

    lines += ["## MAE (m3/m3) and skill vs persistence", "",
              "| Model | " + " | ".join(f"{h}-day MAE | {h}-day skill" for h in horizons) + " |",
              "|---|" + "---:|---:|" * len(horizons)]
    for m in models:
        parts = []
        for h in horizons:
            r = cell.get((h, m))
            parts += [f"{r['mae']:.5f}" if r else "", pct(r["skill_mae"]) if r and m != BASE else ""]
        lines.append(f"| {m} | " + " | ".join(parts) + " |")

    lines += ["", "## RMSE (m3/m3) and skill vs persistence", "",
              "| Model | " + " | ".join(f"{h}-day RMSE | {h}-day skill" for h in horizons) + " |",
              "|---|" + "---:|---:|" * len(horizons)]
    for m in models:
        parts = []
        for h in horizons:
            r = cell.get((h, m))
            parts += [f"{r['rmse']:.5f}" if r else "", pct(r["skill_rmse"]) if r and m != BASE else ""]
        lines.append(f"| {m} | " + " | ".join(parts) + " |")

    lines += ["", "## Rows scored", "", "| Horizon | Validation rows |", "|---:|---:|"]
    for h in horizons:
        lines.append(f"| {h} | {cell[(h, models[0])]['n']:,} |")

    if settings:
        lines += ["", "## Settings chosen on validation", "",
                  "| Horizon | Model | Setting | Iterations |", "|---:|---|---|---:|"]
        lines += [f"| {h} | {m} | `{s}` | {it} |" for h, m, s, it in settings]
    path.write_text("\n".join(lines) + "\n")


def style(ax):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, length=0, labelsize=9)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def spread_labels(ends, gap):
    """Nudge end-of-line labels apart so two lines ending close together stay readable.
    ends: list of (y, text, colour). Returns the same with adjusted y."""
    placed = []
    for y, text, color in sorted(ends):
        if placed and y - placed[-1][0] < gap:
            y = placed[-1][0] + gap
        placed.append((y, text, color))
    return placed


def figure(rows, out_dir):
    horizons = sorted({r["horizon"] for r in rows})
    models = [m for m in dict.fromkeys(r["model"] for r in rows) if m not in NOT_DRAWN]
    cell = {(r["horizon"], r["model"]): r for r in rows}
    xs = range(len(horizons))                       # evenly spaced: 1, 3, 7 are labels, not a scale
    panels = [("mae", "MAE (m3/m3)", lambda v: v, "MAE on validation"),
              ("skill_mae", "% better than persistence", lambda v: 100 * v, "MAE skill vs persistence")]
    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.9), layout="constrained")
    for ax, (key, ylabel, scale, title) in zip(axes, panels):
        ends, top = [], 0.0
        for m in models:
            if key == "skill_mae" and m == BASE:
                continue                             # persistence is the zero line here
            pts = [(x, scale(cell[(h, m)][key])) for x, h in zip(xs, horizons)
                   if (h, m) in cell and cell[(h, m)][key] is not None]
            if not pts:
                continue
            color = COLORS.get(m, INK)
            ax.plot([p[0] for p in pts], [p[1] for p in pts], color=color, linewidth=2,
                    marker="o", markersize=6, label=m)
            ends.append((pts[-1][1], m, color))
            top = max(top, max(p[1] for p in pts))
        if key == "skill_mae":
            ax.axhline(0, color=MUTED, linewidth=1)
        low, high = ax.get_ylim()
        for y, text, color in spread_labels(ends, (high - low) * 0.07):
            ax.annotate(text, (len(horizons) - 1, y), xytext=(8, 0), textcoords="offset points",
                        va="center", fontsize=9, color=INK)
        ax.set_xticks(list(xs), [f"{h}-day" for h in horizons])
        ax.set_xlim(-0.25, len(horizons) - 1 + 0.75)
        ax.set_ylabel(ylabel, color=MUTED, fontsize=9)
        ax.set_title(title, loc="left", fontsize=9.5, color=INK)
        if key == "mae":
            ax.set_ylim(0, top * 1.12)
        style(ax)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, fontsize=9, loc="outside upper right",
               ncols=len(labels), labelcolor=INK)
    fig.suptitle("Baselines by forecast horizon, soil moisture near 5 cm", x=0.01, ha="left",
                 fontsize=12, color=INK, fontweight="bold")
    fig.get_layout_engine().set(rect=(0, 0.06, 1, 0.94))
    note = "Validation stations. "
    hidden = [f"{h}-day {cell[(h, m)]['mae']:.3f}" for m in NOT_DRAWN for h in horizons if (h, m) in cell]
    if hidden:
        note += f"Climatology is off the scale and not drawn (MAE {', '.join(hidden)})."
    fig.text(0.01, 0.012, note, fontsize=8, color=MUTED, ha="left", va="bottom")
    out_dir.mkdir(parents=True, exist_ok=True)
    for ext in ("png", "svg"):
        fig.savefig(out_dir / f"baselines_by_horizon.{ext}", dpi=300, facecolor="white")
        print("wrote", out_dir / f"baselines_by_horizon.{ext}")
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("results_dir", type=Path, help="Folder holding h1/, h3/, h7/")
    ap.add_argument("--out", type=Path, default=None, help="Folder for the summary files")
    ap.add_argument("--figures", type=Path, default=Path("figures/baselines"))
    args = ap.parse_args()
    out = args.out or args.results_dir
    out.mkdir(parents=True, exist_ok=True)
    rows, missing = load(args.results_dir)
    if not rows:
        raise SystemExit(f"no h<H>/val_metrics.csv under {args.results_dir}")
    write_csv(rows, out / "baselines_summary.csv")
    write_markdown(rows, chosen_settings(args.results_dir), missing, out / "baselines_summary.md")
    print("wrote", out / "baselines_summary.csv")
    print("wrote", out / "baselines_summary.md")
    if missing:
        print("skipped (not run yet): horizon", ", ".join(str(h) for h in missing))
    figure(rows, args.figures)


if __name__ == "__main__":
    main()
