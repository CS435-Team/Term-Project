"""Figures for the mvp pipeline's Spark results (laptop, no Spark).

    python pipeline/jobs/figures.py RESULTS FIGURES [--initial-timings REGION=runs.csv ...]

RESULTS is the results/ folder (reads RESULTS/<region>/mvp/). Needs pandas and matplotlib.
Writes, for every region that has mvp results:
    RESULTS/<region>/mvp/models_for_figures.csv   test_metrics.csv plus the forest's rows, one
                                                  table the GRU report can read with --compare
    RESULTS/<region>/mvp/timings.csv              seconds per step, the latest finished run of each
    FIGURES/<region>_forest_grid                  validation MAE and seconds per forest setting
and, when --initial-timings is given (runs.csv from pipeline/run.sh, the initial pipeline;
repeat a region to add files):
    FIGURES/timing_by_stage                       seconds per stage, initial against streamlined (mvp)
    FIGURES/timing_by_stage.csv                   the numbers in it

Timings are single runs made at different times on a shared cluster: read them as rough.
"""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.patches import Patch

INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"          # same as the team's figure scripts
INITIAL, STREAMLINED = "#b9bec6", "#44546a"                # the reference recedes; neither is a model colour
STAGES = ["hourly table to features", "baselines", "random forest"]
TEAM_STAGE = {"clean": STAGES[0], "features": STAGES[0], "baselines": STAGES[1],
              "rf_grid": STAGES[2], "rf_val": STAGES[2], "rf_final": STAGES[2]}
MVP_STAGE = {"preprocess": STAGES[0], "baseline": STAGES[1], "random_forest": STAGES[2]}
DEPTH_STYLE = {5: ("#f2a9a9", "o"), 10: ("#ec4647", "s"), 15: ("#8f1d1e", "^")}   # the forest's red, light to dark


def tidy(ax):
    ax.grid(color=GRID, linewidth=0.8)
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


def seconds_per_stage(table, step_column, stage_of):
    """Seconds per stage: the last successful run of each step (and horizon), added up."""
    ok = table[table["status"] == "ok"].copy()
    ok["bucket"] = ok[step_column].map(stage_of)
    keys = [step_column] + (["horizon"] if "horizon" in ok else [])
    last = ok.dropna(subset=["bucket"]).fillna({"horizon": 0}).groupby(keys, as_index=False).last()
    return last.groupby("bucket")["seconds"].sum()


def write_models_table(folder):
    """The baselines' test table and the forest's, as one file. The forest has no intervals yet."""
    models = pd.read_csv(folder / "test_metrics.csv")
    forest = pd.read_csv(folder / "rf_metrics.csv")
    forest = forest[forest["model"] != "persistence"]
    pd.concat([models, forest], ignore_index=True).to_csv(folder / "models_for_figures.csv", index=False)


def write_timings(folder):
    """steps.csv keeps every attempt; the report wants the latest finished run of each step."""
    steps = pd.read_csv(folder / "steps.csv")
    final = steps[steps.status == "ok"].groupby("step", sort=False).tail(1)
    final[["region", "step", "seconds", "executor_memory", "started_utc"]].to_csv(folder / "timings.csv", index=False)


def draw_forest_grid(folder, region, path):
    grid = pd.read_csv(folder / "rf_grid.csv")
    horizons = sorted(grid["horizon"].unique())
    figure, axes = plt.subplots(2, len(horizons), figsize=(3.4 * len(horizons), 5.2), sharex=True, sharey="row")
    for column, horizon in enumerate(horizons):
        part = grid[grid["horizon"] == horizon]
        for depth, (colour, marker) in DEPTH_STYLE.items():
            rows = part[part["maxDepth"] == depth].sort_values("numTrees")
            for ax, value in zip(axes[:, column], ("val_mae", "seconds")):
                ax.plot(rows["numTrees"], rows[value], color=colour, marker=marker, markersize=7, linewidth=2,
                        markeredgecolor="white", markeredgewidth=1.2, label=f"depth {depth}")
        chosen = part[part["chosen"] == 1]
        axes[0, column].plot(chosen["numTrees"], chosen["val_mae"], linestyle="", marker="o", markersize=15,
                             markerfacecolor="none", markeredgecolor=INK, markeredgewidth=1.5)
        axes[0, column].set_title(f"{horizon} day" + ("s" if horizon > 1 else ""), fontsize=9, color=INK, loc="left")
        axes[1, column].set_xlabel("trees", color=INK, fontsize=9)
        axes[1, column].set_xticks(sorted(part["numTrees"].unique()))
    for ax in axes.ravel():
        tidy(ax)
    axes[0, 0].set_ylabel("validation MAE (m³/m³)", color=INK, fontsize=9)
    axes[1, 0].set_ylabel("seconds to train", color=INK, fontsize=9)
    axes[0, -1].legend(frameon=False, fontsize=9, labelcolor=INK)
    figure.suptitle(f"Random forest grid, {region}", x=0.02, ha="left", fontsize=12, color=INK, fontweight="bold")
    figure.text(0.02, -0.02, "Ring: the setting kept (lowest validation MAE on days with exact lags).",
                fontsize=8.5, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


def draw_timing(timings, path):
    """timings: {region: {"initial": Series, "streamlined": Series}} of seconds per stage."""
    regions = list(timings)
    figure, axes = plt.subplots(1, len(regions), figsize=(5.2 * len(regions), 3.4), sharey=True)
    axes = [axes] if len(regions) == 1 else list(axes)
    rows = []
    for ax, region in zip(axes, regions):
        for offset, (who, colour) in ((0.2, ("initial", INITIAL)), (-0.2, ("streamlined", STREAMLINED))):
            for i, stage in enumerate(STAGES):
                y = len(STAGES) - 1 - i + offset
                seconds = timings[region][who].get(stage)
                if seconds is None or pd.isna(seconds):
                    ax.text(0, y, "  not timed", va="center", fontsize=8.5, color=MUTED)
                    continue
                rows.append(dict(region=region, stage=stage, pipeline=who, seconds=int(seconds)))
                ax.barh(y, seconds, height=0.36, color=colour)
                ax.text(seconds, y, f"  {int(seconds)} s", va="center", fontsize=9, color=INK)
        ax.set_yticks(range(len(STAGES)), STAGES[::-1])
        ax.set_title(region.replace("_", " ").title(), fontsize=10, color=INK, loc="left")
        ax.set_xlabel("seconds", color=INK, fontsize=9)
        ax.margins(x=0.18)
        tidy(ax)
        ax.grid(axis="y", visible=False)
    figure.legend(handles=[Patch(color=INITIAL, label="initial pipeline"),
                           Patch(color=STREAMLINED, label="streamlined pipeline")],
                  loc="upper right", ncols=2, frameon=False, fontsize=9, labelcolor=INK)
    figure.suptitle("Wall-clock seconds per stage, horizons 1, 3 and 7 together", x=0.02, ha="left",
                    fontsize=12, color=INK, fontweight="bold")
    figure.text(0.02, -0.06, "Single runs at different times on a shared 5-worker cluster. Ingest is the same "
                "parser for both and is left out.\nThe initial pipeline starts one Spark job per stage and horizon; "
                "the streamlined one starts one per stage.", fontsize=8.5, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)
    pd.DataFrame(rows).to_csv(path.with_suffix(".csv"), index=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("results")
    parser.add_argument("figures")
    parser.add_argument("--initial-timings", nargs="*", default=[], metavar="REGION=runs.csv")
    args = parser.parse_args()
    results, figures = Path(args.results), Path(args.figures)

    initial_files = {}
    for item in args.initial_timings:
        region, path = item.split("=", 1)
        initial_files.setdefault(region, []).append(path)

    timings = {}
    for folder in sorted(results.glob("*/mvp")):
        region = folder.parent.name
        write_models_table(folder)
        write_timings(folder)
        draw_forest_grid(folder, region.replace("_", " ").title(), figures / f"{region}_forest_grid")
        if region in initial_files:
            initial = pd.concat([pd.read_csv(path) for path in initial_files[region]], ignore_index=True)
            timings[region] = dict(initial=seconds_per_stage(initial, "stage", TEAM_STAGE),
                                   streamlined=seconds_per_stage(pd.read_csv(folder / "steps.csv"), "step", MVP_STAGE))
    if timings:
        draw_timing(timings, figures / "timing_by_stage")
        print(pd.read_csv(figures / "timing_by_stage.csv").pivot_table(
            index=["region", "stage"], columns="pipeline", values="seconds", sort=False).to_string())


if __name__ == "__main__":
    main()
