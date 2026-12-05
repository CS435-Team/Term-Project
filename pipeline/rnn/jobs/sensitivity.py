"""GRU step 6 (laptop, no Spark, no GPU): the settings sweep as a sensitivity analysis.

    python sensitivity.py SWEEPS TABLES FIGURES [--region NAME] [--chosen no_static_mae] [--top 5]

--top N keeps the N best settings and the default in sensitivity.md and the two settings
figures; sensitivity.csv and sensitivity_runs.csv always have every setting.

Settings are named in the figures by what they change from the default, not by their codes.

SWEEPS is a fetched sweep folder: h<H>/<setting>_s<seed>/h<H>/summary.json and log.csv, as
sweep.sh writes them. Needs pandas and matplotlib. Writes:
    TABLES/sensitivity.csv          per setting and horizon: seeds, mean / spread / min / max of
                                    validation MAE, skill vs persistence, epoch kept, change
                                    against the baseline, and whether that change is clear
    TABLES/sensitivity.md           the same as one report table, plus what each setting changes
    TABLES/sensitivity_runs.csv     one row per run (setting, seed, horizon)
    FIGURES/sensitivity_settings    change in validation MAE against the baseline, every seed
    FIGURES/sensitivity_epochs      the epoch kept by early stopping, per setting
    FIGURES/sensitivity_curves      validation MAE per epoch: baseline against the chosen setting

Everything here is VALIDATION only: the sweep makes no test predictions. "Clear" means the
gap between the two means is larger than twice the larger of the two seed spreads; with
three seeds that is a rule of thumb, not a test.
"""
import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from report import INK, MUTED, save, tidy, write_table

GRU, FADED = "#9a6b00", "#b9bec6"                # the GRU's colour for the chosen setting; the rest recede
DEFAULTS = dict(loss="huber", dropout=0.0, no_static=False, hidden=64, seq_len=30, weight_decay=0.0)
WORDS = dict(loss=lambda v: f"{v.upper() if v == 'mae' else v.title()} loss", dropout=lambda v: f"dropout {v:g}",
             no_static=lambda v: "no station attributes", hidden=lambda v: f"{v} hidden units",
             seq_len=lambda v: f"{v}-day window", weight_decay=lambda v: f"weight decay {v:g}")


# The default row is named by the settings the other rows change. DEFAULT_MEANS is all of them.
DEFAULT_LABEL = "Huber loss, station attributes, no dropout (default)"
SHOWN = [""]        # set by --top: a sentence for the figure notes saying what was left out
DEFAULT_MEANS = "Huber loss, station attributes, no dropout, 64 hidden units, 30-day window, no weight decay"


def describe(summary):
    """What a run changed from the defaults, in words."""
    changed = [WORDS[key](summary.get(key) or DEFAULTS[key]) for key in DEFAULTS
               if (summary.get(key) or DEFAULTS[key]) != DEFAULTS[key]]
    return ", ".join(changed) or DEFAULT_LABEL


def load_runs(sweeps):
    runs, curves = [], []
    for summary_path in sorted(Path(sweeps).glob("h*/*_s*/h*/summary.json")):
        setting, seed = summary_path.parts[-3].rsplit("_s", 1)
        summary = json.loads(summary_path.read_text())
        runs.append(dict(setting=setting, seed=int(seed), horizon=summary["horizon"],
                         changes=describe(summary), val_mae=summary["val_mae"],
                         persistence_mae=summary["persistence_val_mae"],
                         skill=summary["skill_vs_persistence"], best_epoch=summary["best_epoch"]))
        log = pd.read_csv(summary_path.with_name("log.csv"))
        curves.append(log.assign(setting=setting, seed=int(seed), horizon=summary["horizon"]))
    if not runs:
        raise SystemExit(f"no sweep runs under {sweeps}")
    return pd.DataFrame(runs), pd.concat(curves, ignore_index=True)


def summarize(runs):
    table = (runs.groupby(["horizon", "setting", "changes"], as_index=False)
             .agg(seeds=("seed", "count"), mean_mae=("val_mae", "mean"), spread=("val_mae", "std"),
                  min_mae=("val_mae", "min"), max_mae=("val_mae", "max"),
                  skill=("skill", "mean"), best_epoch=("best_epoch", "mean")))
    base = table[table["setting"] == "baseline"].set_index("horizon")
    table["change_vs_baseline"] = table["mean_mae"] / table["horizon"].map(base["mean_mae"]) - 1
    gap = (table["mean_mae"] - table["horizon"].map(base["mean_mae"])).abs()
    noise = pd.concat([table["spread"], table["horizon"].map(base["spread"])], axis=1).max(axis=1)
    table["clear"] = (gap > 2 * noise) & (table["setting"] != "baseline")
    return table


def labels_for(table, order, chosen):
    """Tick labels: what each setting changes, with the chosen one marked."""
    words = table.drop_duplicates("setting").set_index("setting")["changes"]
    return [words[setting] + (" (chosen)" if setting == chosen else "") for setting in order]


def setting_order(table):
    """Best first, by rank averaged over the horizons, so every panel uses the same order."""
    ranks = table.assign(rank=table.groupby("horizon")["mean_mae"].rank())
    return list(ranks.groupby("setting")["rank"].mean().sort_values().index)


def write_markdown(table, order, horizons, path, region, tried):
    lines = [f"# GRU settings sweep{', ' + region if region else ''} (validation only)", "",
             "Mean validation MAE over the seeds ± their spread, and the change against the default.",
             f"Default settings: {DEFAULT_MEANS}.",
             "**Bold** = a clear change (gap larger than twice the seed spread).",
             *([f"The {len(order) - 1} best of the {tried - 1} settings tried, by rank averaged over the horizons; "
                "all of them: `sensitivity.csv`."] if len(order) < tried else []), "",
             "| Setting | What it changes | " + " | ".join(f"{h} day" + ("s" if h > 1 else "") for h in horizons) + " |",
             "| --- | --- | " + " | ".join("---" for _ in horizons) + " |"]
    for setting in order:
        rows = table[table["setting"] == setting].set_index("horizon")
        cells = []
        for horizon in horizons:
            row = rows.loc[horizon]
            change = "" if setting == "baseline" else f" ({100 * row['change_vs_baseline']:+.1f}%)"
            cell = f"{row['mean_mae']:.5f} ± {row['spread']:.5f}{change}"
            cells.append(f"**{cell}**" if row["clear"] else cell)
        lines.append(f"| `{setting}` | {rows['changes'].iloc[0]} | " + " | ".join(cells) + " |")
    lines += ["", "Skill vs persistence (mean over seeds) and the epoch early stopping kept:", "",
              "| Setting | " + " | ".join(f"{h} d skill | {h} d epoch" for h in horizons) + " |",
              "| --- | " + " | ".join("---: | ---:" for _ in horizons) + " |"]
    for setting in order:
        rows = table[table["setting"] == setting].set_index("horizon")
        lines.append(f"| `{setting}` | " + " | ".join(
            f"{100 * rows.loc[h, 'skill']:+.1f}% | {rows.loc[h, 'best_epoch']:.1f}" for h in horizons) + " |")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def panels(horizons, height):
    figure, axes = plt.subplots(1, len(horizons), figsize=(3.6 * len(horizons) + 3.6, height), sharey=True)
    return figure, ([axes] if len(horizons) == 1 else list(axes))


def draw_settings(runs, table, order, horizons, chosen, title, path):
    figure, axes = panels(horizons, 0.42 * len(order) + 1.8)
    for ax, horizon in zip(axes, horizons):
        base = table[(table["horizon"] == horizon) & (table["setting"] == "baseline")].iloc[0]
        base_runs = runs[(runs["horizon"] == horizon) & (runs["setting"] == "baseline")]["val_mae"]
        ax.axvspan(100 * (base_runs.min() / base["mean_mae"] - 1), 100 * (base_runs.max() / base["mean_mae"] - 1),
                   color=FADED, alpha=0.35, linewidth=0)
        ax.axvline(0, color=INK, linewidth=1)
        for i, setting in enumerate(order):
            y = len(order) - 1 - i
            colour = GRU if setting == chosen else MUTED
            seeds = runs[(runs["horizon"] == horizon) & (runs["setting"] == setting)]["val_mae"]
            mean = table[(table["horizon"] == horizon) & (table["setting"] == setting)]["change_vs_baseline"].iloc[0]
            ax.plot(100 * (seeds / base["mean_mae"] - 1), [y] * len(seeds), linestyle="", marker="o",
                    markersize=5, color=colour, alpha=0.55, markeredgewidth=0)
            ax.plot(100 * mean, y, linestyle="", marker="D", markersize=8, color=colour,
                    markeredgecolor="white", markeredgewidth=1.4)
        ax.set_yticks(range(len(order)), labels_for(table, order, chosen)[::-1])
        ax.set_title(f"{horizon}-day forecast", fontsize=9.5, color=INK, loc="left")
        ax.set_xlabel("change in validation MAE vs default (%)", color=MUTED, fontsize=9)
        tidy(ax)
        ax.grid(axis="y", visible=False)
    figure.suptitle(title, x=0.01, ha="left", fontsize=12, color=INK)
    figure.text(0.01, -0.07, "Each row is the default model with the named settings changed, trained with 3 random seeds "
                "and scored on the validation stations.\nDots: one seed each. Diamonds: the mean. Left of zero is "
                "better. Grey band: how far the default's own seeds spread, so a row inside it is not a real change.\n"
                f"Default: {DEFAULT_MEANS}.{SHOWN[0]}", fontsize=8, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


def draw_epochs(runs, table, order, horizons, chosen, title, path):
    figure, axes = panels(horizons, 0.42 * len(order) + 1.8)
    for ax, horizon in zip(axes, horizons):
        for i, setting in enumerate(order):
            y = len(order) - 1 - i
            colour = GRU if setting == chosen else MUTED
            epochs = runs[(runs["horizon"] == horizon) & (runs["setting"] == setting)]["best_epoch"]
            ax.hlines(y, 0, epochs.mean(), color=colour, linewidth=3, alpha=0.5)
            ax.plot(epochs, [y] * len(epochs), linestyle="", marker="o", markersize=5, color=colour, markeredgewidth=0)
        ax.set_yticks(range(len(order)), labels_for(table, order, chosen)[::-1])
        ax.set_title(f"{horizon}-day forecast", fontsize=9.5, color=INK, loc="left")
        ax.set_xlabel("epoch kept by early stopping", color=MUTED, fontsize=9)
        ax.set_xlim(left=0)
        tidy(ax)
        ax.grid(axis="y", visible=False)
    figure.suptitle(title, x=0.01, ha="left", fontsize=12, color=INK)
    figure.text(0.01, -0.04, "Bar: mean over seeds. Dots: each seed. A later epoch means the model kept "
                f"improving on validation for longer before overfitting.{SHOWN[0]}", fontsize=8, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


def draw_curves(curves, runs, horizons, chosen, title, path):
    figure, axes = plt.subplots(1, len(horizons), figsize=(3.9 * len(horizons), 3.6))
    axes = [axes] if len(horizons) == 1 else list(axes)
    for ax, horizon in zip(axes, horizons):
        persistence = runs[runs["horizon"] == horizon]["persistence_mae"].iloc[0]
        ax.axhline(persistence, color=INK, linewidth=1, linestyle=(0, (4, 3)))
        ax.annotate("persistence", (1, persistence), xytext=(0, 3), textcoords="offset points", fontsize=8, color=MUTED)
        for setting, colour in (("baseline", MUTED), (chosen, GRU)):
            label = runs[runs["setting"] == setting]["changes"].iloc[0] + (" (chosen)" if setting == chosen else "")
            part = curves[(curves["horizon"] == horizon) & (curves["setting"] == setting)]
            for n, (_, one) in enumerate(part.groupby("seed")):
                ax.plot(one["epoch"], one["val_mae"], color=colour, linewidth=1.6, alpha=0.8,
                        label=label if n == 0 else None)
        ax.set_title(f"{horizon}-day forecast", fontsize=9.5, color=INK, loc="left")
        ax.set_xlabel("training epoch", color=MUTED, fontsize=9)
        tidy(ax)
    axes[0].set_ylabel("validation MAE (m³/m³)", color=MUTED, fontsize=9)
    figure.legend(*axes[0].get_legend_handles_labels(), loc="lower right", bbox_to_anchor=(0.99, -0.09),
                  frameon=False, fontsize=9, labelcolor=INK)       # beside the note, clear of the title
    figure.suptitle(title, x=0.01, ha="left", fontsize=12, color=INK)
    figure.text(0.01, -0.07, "One line per random seed. A run stops 6 epochs after its best validation MAE, so a short "
                "line is a model that stopped improving early.\n"
                f"Default: {DEFAULT_MEANS}.", fontsize=8, color=MUTED, ha="left")
    figure.tight_layout()
    save(figure, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("sweeps")
    parser.add_argument("tables")
    parser.add_argument("figures")
    parser.add_argument("--region", default="")
    parser.add_argument("--chosen", default="no_static_mae", help="the setting to highlight")
    parser.add_argument("--top", type=int, default=0, help="show only the N best settings and the default")
    args = parser.parse_args()
    tables, figures = Path(args.tables), Path(args.figures)

    runs, curves = load_runs(args.sweeps)
    table = summarize(runs)
    order, horizons = setting_order(table), sorted(table["horizon"].unique())
    write_table(tables / "sensitivity_runs.csv", runs.to_dict("records"))
    write_table(tables / "sensitivity.csv", table.to_dict("records"))
    tried = len(order)
    if args.top and args.top < tried - 1:
        best = [setting for setting in order if setting != "baseline"][:args.top]
        order = [setting for setting in order if setting in best or setting in ("baseline", args.chosen)]
    write_markdown(table, order, horizons, tables / "sensitivity.md", args.region, tried)
    if len(order) < tried:
        SHOWN[0] = f" Shown: the {len(order) - 1} best of the {tried - 1} settings tried."

    where = f", {args.region}" if args.region else ""
    draw_settings(runs, table, order, horizons, args.chosen,
                  f"GRU sensitivity analysis{where}: how much each setting changes validation error",
                  figures / "sensitivity_settings")
    draw_epochs(runs, table, order, horizons, args.chosen,
                f"GRU sensitivity analysis{where}: how long each setting keeps improving",
                figures / "sensitivity_epochs")
    draw_curves(curves, runs, horizons, args.chosen,
                f"GRU validation error while training{where}: default against the chosen setting",
                figures / "sensitivity_curves")
    print((tables / "sensitivity.md").read_text())


if __name__ == "__main__":
    main()
