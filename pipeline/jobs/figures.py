"""Figures for the mvp pipeline's Spark results (laptop, no Spark).

    python pipeline/jobs/figures.py RESULTS FIGURES [--initial-timings REGION=runs.csv ...]

RESULTS is the results/ folder (reads RESULTS/<region>/mvp/). Needs pandas and matplotlib.
Writes, for every region that has mvp results:
    RESULTS/<region>/mvp/models_for_figures.csv   test_metrics.csv plus the forest's rows, one
                                                  table the GRU report can read with --compare
    RESULTS/<region>/mvp/timings.csv              seconds per step, the latest finished run of each
    FIGURES/<region>_forest_grid                  validation MAE and seconds per forest setting
    FIGURES/forest_importance                     what the chosen forests lean on, inputs in groups,
                                                  per horizon and region (.csv has the numbers)
and, for the regions that have RESULTS/<region>/mvp/eval/ (every model on the same rows):
    FIGURES/models_skill_by_horizon               skill vs persistence, one row of panels per region
    FIGURES/models_mae_rmse_r2_<group>            MAE, RMSE and R2 against persistence by horizon,
                                                  for known and for new stations in 2026
    FIGURES/models_metrics.md                     the MAE, RMSE and R2 values themselves
Figures follow scripts/evaluate_figures.py: its colours, model names, panel titles and notes.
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
# Same as scripts/evaluate_figures.py, plus the GRU. Blue and orange stay free: in the
# team's other figures they mean SNOTEL and USCRN.
MODEL_COLORS = {"linear": "#6a4ce2", "huber": "#00b894", "rf": "#ec4647", "gru": "#9a6b00"}
CELLS = [("val", "Validation: new stations, before 2026"), ("T1_future", "Test: known stations, 2026"),
         ("T2_new_stations", "Test: new stations, before 2026"), ("T3_both", "Test: new stations, 2026")]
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
        figure.savefig(path.with_suffix(f".{extension}"), dpi=300, bbox_inches="tight", facecolor="white")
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
        axes[0, column].set_title(f"{horizon} day" + ("s" if horizon > 1 else ""), fontsize=9.5, color=INK, loc="left")
        axes[1, column].set_xlabel("trees", color=MUTED, fontsize=9)
        axes[1, column].set_xticks(sorted(part["numTrees"].unique()))
    for ax in axes.ravel():
        tidy(ax)
    axes[0, 0].set_ylabel("validation MAE (m³/m³)", color=MUTED, fontsize=9)
    axes[1, 0].set_ylabel("seconds to train", color=MUTED, fontsize=9)
    axes[0, -1].legend(frameon=False, fontsize=9, labelcolor=INK)
    figure.suptitle(f"Random forest grid, {region}", x=0.01, ha="left", fontsize=12, color=INK)
    figure.text(0.01, -0.02, "Ring: the setting kept (lowest validation MAE on days with exact lags).",
                fontsize=8, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


# Inputs in the groups a reader thinks in. First match wins; anything unmatched is a station attribute.
INPUT_GROUPS = [("past soil moisture", ("sm_",)), ("rain", ("p_sum", "has_precip")),
                ("air temperature", ("ta_",)), ("soil temperature", ("ts_",)),
                ("snow", ("sweq_", "sd_", "has_snow")), ("time of year", ("doy_",))]
STATION_GROUP = "station attributes"
# Horizon is an ordered quantity: one hue (the forest's red), dark to light.
HORIZON_REDS = {1: "#8f1d1f", 3: "#ec4647", 7: "#f4a9a9"}


def input_group(feature):
    return next((group for group, starts in INPUT_GROUPS if feature.startswith(starts)), STATION_GROUP)


def draw_importance(tables, path):
    """tables: {region: rf_importances.csv as a frame}. Spark's importance, summed within each group."""
    groups = [group for group, _ in INPUT_GROUPS] + [STATION_GROUP]
    figure, axes = plt.subplots(1, len(tables), figsize=(5.0 * len(tables) + 1.2, 4.6), sharey=True, sharex=True)
    axes = [axes] if len(tables) == 1 else list(axes)
    rows = []
    for ax, (region, table) in zip(axes, tables.items()):
        shares = (table.assign(group=table["feature"].map(input_group))
                  .groupby(["horizon", "group"])["importance"].sum().mul(100))
        horizons = sorted(table["horizon"].unique())
        for n, horizon in enumerate(horizons):
            for i, group in enumerate(groups):
                share = shares.get((horizon, group), 0.0)
                y = len(groups) - 1 - i + 0.27 * (len(horizons) - 1) / 2 - 0.27 * n
                ax.barh(y, share, height=0.24, color=HORIZON_REDS.get(horizon, MUTED))
                ax.text(share, y, f" {share:.0f}%", va="center", fontsize=8, color=INK)
                rows.append(dict(region=region, horizon=horizon, group=group, importance_percent=round(share, 1)))
        ax.set_yticks(range(len(groups)), groups[::-1])
        ax.set_title(region.replace("_", " ").title(), fontsize=9.5, color=INK, loc="left")
        ax.set_xlabel("share of the forest's importance (%)", color=MUTED, fontsize=9)
        ax.margins(x=0.12)
        tidy(ax)
        ax.grid(axis="y", visible=False)
    figure.legend(handles=[Patch(color=colour, label=f"{h}-day forecast") for h, colour in HORIZON_REDS.items()],
                  loc="upper right", ncols=3, frameon=False, fontsize=9, labelcolor=INK)
    figure.suptitle("What the random forest relies on", x=0.01, ha="left", fontsize=12, color=INK)
    figure.text(0.01, -0.09, "Spark's feature importance (gain from each split, weighted by the rows it sees) for the chosen "
                "forest, summed over the inputs in each group.\nPast soil moisture: the 1-, 3- and 7-day lags. Station "
                "attributes: elevation, position, soil texture, land cover, climate class.\nCorrelated inputs share "
                "credit, so read the groups, not single inputs. One forest per bar.", fontsize=8, color=MUTED, ha="left")
    figure.tight_layout(rect=(0, 0, 1, 0.95))
    save(figure, path)
    pd.DataFrame(rows).to_csv(path.with_suffix(".csv"), index=False)


def region_strip(ax, region):
    """The region's name down the right edge of a row of panels."""
    ax.annotate(region.replace("_", " ").title(), xy=(1.03, 0.5), xycoords="axes fraction", rotation=270,
                va="center", ha="left", fontsize=9.5, color=INK)


def model_lines(ax, table, cell, value, low=None, high=None):
    """One line per model across the horizons, drawn the way scripts/evaluate_figures.py does:
    horizons evenly spaced, models nudged apart so their intervals stay readable."""
    horizons = sorted(table["horizon"].unique())
    drawn = [model for model in MODEL_COLORS if (table["model"] == model).any()]
    ax.axhline(0, color=MUTED, linewidth=1)
    rows = []
    for i, model in enumerate(drawn):
        part = table[(table["cell"] == cell) & (table["model"] == model)].set_index("horizon").reindex(horizons)
        xs = [x + (i - (len(drawn) - 1) / 2) * 0.09 for x in range(len(horizons))]
        bars = None if low is None else [part[value] - part[low], part[high] - part[value]]
        ax.errorbar(xs, part[value], yerr=bars, color=MODEL_COLORS[model], linewidth=2, marker="o",
                    markersize=6, capsize=3, elinewidth=1.2, label=model)
        rows += [dict(cell=cell, horizon=h, model=model, value=round(float(part.loc[h, value]), 3)) for h in horizons]
    ax.set_xticks(range(len(horizons)), [f"{h}-day" for h in horizons])
    ax.set_xlim(-0.5, len(horizons) - 0.5)
    tidy(ax)
    ax.grid(axis="x", visible=False)
    return rows


def against_persistence(table):
    """Each model next to persistence on the same rows, in the units the figures use."""
    base = table[table["model"] == "persistence"].set_index(["horizon", "cell"])
    keys = pd.MultiIndex.from_frame(table[["horizon", "cell"]])
    return table.assign(
        mae_skill=100 * table["skill_vs_persistence"], mae_low=100 * table["skill_ci_lo"],
        mae_high=100 * table["skill_ci_hi"],
        rmse_skill=100 * (1 - table["rmse"] / base["rmse"].reindex(keys).to_numpy()),
        r2_gain=100 * (table["r2"] - base["r2"].reindex(keys).to_numpy()))


def draw_models_skill(tables, path):
    """tables: {region: eval/test_metrics.csv as a frame}. One row of panels per region."""
    cells = [(cell, name) for cell, name in CELLS if all((t["cell"] == cell).any() for t in tables.values())]
    figure, axes = plt.subplots(len(tables), len(cells), figsize=(3.3 * len(cells) + 0.9, 3.4 * len(tables) + 0.5),
                                sharey=True, sharex=True, squeeze=False)
    rows = []
    for r, (region, table) in enumerate(tables.items()):
        scores = against_persistence(table)
        for ax, (cell, name) in zip(axes[r], cells):
            rows += [dict(region=region, **row) for row in model_lines(ax, scores, cell, "mae_skill", "mae_low", "mae_high")]
            stations = "/".join(sorted({str(n) for n in table[table["cell"] == cell]["stations"]}))
            ax.set_title((f"{name}\n" if r == 0 else "") + f"{stations} stations", color=INK, fontsize=9.5, loc="left")
        axes[r][0].set_ylabel("MAE: % better than persistence", color=MUTED, fontsize=9)
        region_strip(axes[r][-1], region)
    axes[0][0].legend(frameon=False, fontsize=9, labelcolor=INK, loc="best")
    figure.suptitle("Skill against persistence by forecast horizon, soil moisture at 5 cm",
                    color=INK, fontsize=12, x=0.01, ha="left")
    figure.text(0.01, -0.02, "Bars: 95% interval from resampling stations (scripts/evaluate.py). Above 0 = better than "
                "repeating the last known day. Every model on the same rows. Climatology is off the scale; see the tables.",
                color=MUTED, fontsize=8)
    figure.tight_layout()
    save(figure, path)
    pd.DataFrame(rows).rename(columns={"value": "skill_pct"}).to_csv(path.with_suffix(".csv"), index=False)


METRICS = [("mae_skill", "MAE: % better than persistence"), ("rmse_skill", "RMSE: % better than persistence"),
           ("r2_gain", "R²: points above persistence")]


def draw_models_metrics(tables, cell, path):
    """MAE, RMSE and R2 side by side for one evaluation group: the three can rank the models differently."""
    name = dict(CELLS)[cell]
    figure, axes = plt.subplots(len(tables), len(METRICS), figsize=(3.6 * len(METRICS) + 0.9, 3.2 * len(tables) + 0.6),
                                sharex=True, sharey="col", squeeze=False)
    rows = []
    for r, (region, table) in enumerate(tables.items()):
        scores = against_persistence(table)
        for ax, (metric, label) in zip(axes[r], METRICS):
            bars = ("mae_low", "mae_high") if metric == "mae_skill" else (None, None)
            rows += [dict(region=region, metric=metric, **row) for row in model_lines(ax, scores, cell, metric, *bars)]
            if r == 0:
                ax.set_title(label, color=INK, fontsize=9.5, loc="left")
        stations = "/".join(sorted({str(n) for n in table[table["cell"] == cell]["stations"]}))
        axes[r][0].set_ylabel(f"{stations} stations", color=MUTED, fontsize=9)
        region_strip(axes[r][-1], region)
    axes[0][0].legend(frameon=False, fontsize=9, labelcolor=INK, loc="best")
    figure.suptitle(f"MAE, RMSE and R² against persistence by forecast horizon. {name}",
                    color=INK, fontsize=12, x=0.01, ha="left")
    figure.text(0.01, -0.03, "Above 0 = better than repeating the last known day, on the rows every model predicted. "
                "MAE bars: 95% interval from resampling stations; RMSE and R² have no interval.\n"
                "R² in points: 100 × (model R² − persistence R²). MAE weighs every day equally; RMSE and R² "
                "weigh the large misses more.", color=MUTED, fontsize=8)
    figure.tight_layout()
    save(figure, path)
    pd.DataFrame(rows).to_csv(path.with_suffix(".csv"), index=False)


def write_metrics_table(tables, path):
    """MAE, RMSE and R2 themselves, per region, group and horizon, persistence included."""
    order = ["persistence", *MODEL_COLORS]
    lines = ["# MAE, RMSE and R² on the rows every model predicted", "",
             "Made by `pipeline/jobs/figures.py` from `results/<region>/mvp/eval/test_metrics.csv`.",
             "MAE and RMSE in m³/m³. Climatology is in the source tables and left out here.", ""]
    for region, table in tables.items():
        horizons = sorted(table["horizon"].unique())
        for cell, name in CELLS:
            part = table[table["cell"] == cell].set_index(["model", "horizon"])
            if part.empty:
                continue
            lines += [f"## {region.replace('_', ' ').title()}. {name}", "",
                      "| Model | " + " | ".join(f"MAE {h} d | RMSE {h} d | R² {h} d" for h in horizons) + " |",
                      "|---|" + "---:|---:|---:|" * len(horizons)]
            for model in order:
                if model in part.index.get_level_values(0):
                    lines.append(f"| {model} | " + " | ".join(
                        f"{part.loc[(model, h), 'mae']:.5f} | {part.loc[(model, h), 'rmse']:.5f} | "
                        f"{part.loc[(model, h), 'r2']:.4f}" for h in horizons) + " |")
            lines.append("")
    path.write_text("\n".join(lines))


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
                    ax.text(0, y, "  not timed", va="center", fontsize=8, color=MUTED)
                    continue
                rows.append(dict(region=region, stage=stage, pipeline=who, seconds=int(seconds)))
                ax.barh(y, seconds, height=0.36, color=colour)
                ax.text(seconds, y, f"  {int(seconds)} s", va="center", fontsize=9, color=INK)
        ax.set_yticks(range(len(STAGES)), STAGES[::-1])
        ax.set_title(region.replace("_", " ").title(), fontsize=9.5, color=INK, loc="left")
        ax.set_xlabel("seconds", color=MUTED, fontsize=9)
        ax.margins(x=0.18)
        tidy(ax)
        ax.grid(axis="y", visible=False)
    figure.legend(handles=[Patch(color=INITIAL, label="initial pipeline"),
                           Patch(color=STREAMLINED, label="streamlined pipeline")],
                  loc="upper right", ncols=2, frameon=False, fontsize=9, labelcolor=INK)
    figure.suptitle("Wall-clock seconds per stage, horizons 1, 3 and 7 together", x=0.01, ha="left",
                    fontsize=12, color=INK)
    figure.text(0.01, -0.06, "Single runs at different times on a shared 5-worker cluster. Ingest is the same "
                "parser for both and is left out.\nThe initial pipeline starts one Spark job per stage and horizon; "
                "the streamlined one starts one per stage.", fontsize=8, color=MUTED, ha="left")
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

    timings, importances, evaluations = {}, {}, {}
    for folder in sorted(results.glob("*/mvp")):
        region = folder.parent.name
        write_models_table(folder)
        write_timings(folder)
        if (folder / "eval" / "test_metrics.csv").exists():
            evaluations[region] = pd.read_csv(folder / "eval" / "test_metrics.csv")
        if (folder / "rf_importances.csv").exists():
            importances[region] = pd.read_csv(folder / "rf_importances.csv")
        draw_forest_grid(folder, region.replace("_", " ").title(), figures / f"{region}_forest_grid")
        if region in initial_files:
            initial = pd.concat([pd.read_csv(path) for path in initial_files[region]], ignore_index=True)
            timings[region] = dict(initial=seconds_per_stage(initial, "stage", TEAM_STAGE),
                                   streamlined=seconds_per_stage(pd.read_csv(folder / "steps.csv"), "step", MVP_STAGE))
    if evaluations:
        draw_models_skill(evaluations, figures / "models_skill_by_horizon")
        for cell, tag in (("T1_future", "known_stations_2026"), ("T3_both", "new_stations_2026")):
            draw_models_metrics(evaluations, cell, figures / f"models_mae_rmse_r2_{tag}")
        write_metrics_table(evaluations, figures / "models_metrics.md")
    if importances:
        draw_importance(importances, figures / "forest_importance")
    if timings:
        draw_timing(timings, figures / "timing_by_stage")
        print(pd.read_csv(figures / "timing_by_stage.csv").pivot_table(
            index=["region", "stage"], columns="pipeline", values="seconds", sort=False).to_string())


if __name__ == "__main__":
    main()
