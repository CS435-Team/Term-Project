"""Task #9: turn one baselines run into report tables.

Plain Python, standard library only. Runs on the laptop, no Spark.

Input
-----
RESULTS_DIR : a folder written by jobs/train_linear.py and fetched from the
              cluster, e.g. report/data/cluster/task9/four_corners/h1/drop.
              Reads metrics.csv, params.csv, coefficients.csv,
              climate_classes.csv and imputation.csv.

Output
------
RESULTS_DIR/tables/*.csv : wide tables, one row per group and one set of
                           columns per model (overall, by_change, by_month, ...)
DOC                      : a markdown file. Only the part between the two
                           marker lines is rewritten:
                               <!-- tables:start -->  ...  <!-- tables:end -->
                           Text outside the markers (the findings written by
                           hand) is kept. A missing DOC is created.

The script writes tables and definitions only. It makes no claims about what
the numbers mean: those go in the hand-written part of DOC.

Usage:
    python scripts/task9_tables.py RESULTS_DIR [--doc doc/task9-results.md] [--set val]
"""
from __future__ import annotations

import argparse
import csv
import statistics
from pathlib import Path

START, END = "<!-- tables:start -->", "<!-- tables:end -->"
UNTRAINED = ("persistence", "climatology")
METRICS_PER_MODEL = ("mae", "rmse", "r2", "bias", "skill", "rmse_skill")
# file name -> (group_by in metrics.csv, name of the first column)
WIDE_TABLES = {
    "overall.csv": ("all", "group"),
    "by_change.csv": ("change", "change"),
    "by_season.csv": ("season", "season"),
    "by_month.csv": ("month", "month"),
    "by_year.csv": ("year", "year"),
    "by_network.csv": ("network", "network"),
    "by_climate_class.csv": ("climate_kg", "climate_class"),
    "by_station.csv": ("station_id", "station"),
    "by_strict_ok.csv": ("strict_ok", "strict_ok"),      # fill variant only
    "by_max_age.csv": ("max_age", "max_age"),            # fill variant only
}
MODEL_NOTES = {
    "persistence": "yesterday's value: ŷ(d) = sm(d − H)",
    "climatology": "the training mean for the station's climate class on that day of year",
    "linear": "Spark `LinearRegression`, squared-error loss, fitted on the change since the newest known day",
    "huber": "the same model with Huber loss: squared for small errors, absolute for large",
    "linear_by_climate": "one squared-error model per climate class with enough training stations; "
                         "other classes use `linear`",
}
SHOWN_STATIONS = 4      # this many worst and best stations are listed


def read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def number(row: dict, column: str) -> float | None:
    value = row.get(column)
    return None if value in ("", None) else float(value)


def fixed(value: float | None, digits: int = 5) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


def signed(value: float | None, digits: int = 5) -> str:
    return "n/a" if value is None else f"{value:+.{digits}f}"


def percent(value: float | None) -> str:
    return "n/a" if value is None else f"{100 * value:+.1f}%"


def count(value) -> str:
    return f"{int(value):,}"


def markdown_table(head: list[str], rows: list[list], text_columns: int = 1) -> str:
    """A markdown table. The first `text_columns` columns are left-aligned, the rest right."""
    align = ["---"] * text_columns + ["---:"] * (len(head) - text_columns)
    lines = ["| " + " | ".join(head) + " |", "|" + "|".join(align) + "|"]
    lines += ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    return "\n".join(lines)


def by_group(metrics: list[dict], set_name: str, group_by: str) -> dict[str, dict[str, dict]]:
    """{group: {model: metrics row}} for one set and one breakdown, in file order."""
    out: dict[str, dict[str, dict]] = {}
    for row in metrics:
        if row["set"] == set_name and row["group_by"] == group_by:
            out.setdefault(row["group"], {})[row["model"]] = row
    return out


def sort_groups(groups: dict) -> list[str]:
    """Numeric order when every group is a number (month, year), else alphabetical."""
    try:
        return sorted(groups, key=float)
    except ValueError:
        return sorted(groups)


def write_wide_tables(metrics: list[dict], set_name: str, models: list[str],
                      out_dir: Path) -> list[str]:
    """Write one wide CSV per breakdown that the run has. Returns the names written."""
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for name, (group_by, first_column) in WIDE_TABLES.items():
        groups = by_group(metrics, set_name, group_by)
        if not groups:
            continue
        columns = [first_column, "n"] + [f"{m}_{k}" for m in models for k in METRICS_PER_MODEL]
        with (out_dir / name).open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(columns)
            for group in sort_groups(groups):
                cell = groups[group]
                n = next(iter(cell.values()))["n"]
                writer.writerow([group, n] + [cell[m][k] if m in cell else ""
                                              for m in models for k in METRICS_PER_MODEL])
        written.append(name)
    return written


def run_section(params: dict, results_dir: Path) -> str:
    rows = [["Results folder", f"`{results_dir}`"]]
    wanted = [("task", "Task"), ("variant", "Rows used (variant)"), ("features_dir", "Features table"),
              ("train_rows", "Train rows"), ("train_stations", "Train stations"),
              ("val_rows", "Validation rows"), ("val_stations", "Validation stations"),
              ("final", "Test sets scored"), ("huber_epsilon", "Huber epsilon"),
              ("huber_iterations", "Huber iterations"), ("min_class_stations", "Stations for a class model"),
              ("spark_version", "Spark"), ("master", "Master"), ("seconds", "Seconds"),
              ("finished_utc", "Finished (UTC)")]
    for key, label in wanted:
        if key in params:
            value = params[key]
            rows.append([label, count(value) if key.endswith(("_rows", "_stations")) else f"`{value}`"])
    features = params.get("features", "").split()
    if features:
        rows.append([f"Features ({len(features)})", " ".join(f"`{f}`" for f in features)])
    return markdown_table(["Item", "Value"], rows, text_columns=2)


def headline_section(metrics: list[dict], models: list[str]) -> str:
    """Every set and model: the one table the issue asks for."""
    rows = []
    for set_name in dict.fromkeys(r["set"] for r in metrics):
        overall = by_group(metrics, set_name, "all").get("all", {})
        for model in models:
            if model in overall:
                r = overall[model]
                rows.append([set_name, f"`{model}`", count(r["n"]), fixed(number(r, "mae")),
                             fixed(number(r, "rmse")), fixed(number(r, "r2"), 4),
                             signed(number(r, "bias")), fixed(number(r, "p90_abs_error")),
                             percent(number(r, "skill")), percent(number(r, "rmse_skill"))])
    return markdown_table(["Set", "Model", "n", "MAE", "RMSE", "R²", "Bias", "90th pct error",
                           "MAE skill", "RMSE skill"], rows, text_columns=2)


def breakdown_section(metrics: list[dict], set_name: str, group_by: str, label: str,
                      models: list[str], order: list[str] | None = None) -> str | None:
    """One row per group: persistence MAE, then MAE (skill) for every other model."""
    groups = by_group(metrics, set_name, group_by)
    if not groups:
        return None
    total = sum(int(cell["persistence"]["n"]) for cell in groups.values() if "persistence" in cell)
    others = [m for m in models if m != "persistence"]
    rows = []
    for group in order or sort_groups(groups):
        cell = groups.get(group)
        if not cell or "persistence" not in cell:
            continue
        n = int(cell["persistence"]["n"])
        rows.append([group, f"{n:,}", f"{100 * n / total:.1f}%", fixed(number(cell["persistence"], "mae"))]
                    + [f"{fixed(number(cell[m], 'mae'))} ({percent(number(cell[m], 'skill'))})"
                       if m in cell else "n/a" for m in others])
    return markdown_table([label, "n", "Share", "`persistence` MAE"]
                          + [f"`{m}` MAE (skill)" for m in others], rows)


def station_section(metrics: list[dict], set_name: str, trained: list[str]) -> str | None:
    """How many stations each trained model wins at, and the extremes for the best model."""
    stations = by_group(metrics, set_name, "station_id")
    if not stations or not trained:
        return None
    summary, medians = [], {}
    for model in trained:
        skills = sorted(s for s in (number(cell[model], "skill") for cell in stations.values()
                                    if model in cell) if s is not None)
        if not skills:
            continue
        medians[model] = statistics.median(skills)
        summary.append([f"`{model}`", f"{sum(s > 0 for s in skills)} of {len(skills)}",
                        percent(medians[model]), percent(skills[0]), percent(skills[-1])])
    best = max(medians, key=medians.get)
    ranked = sorted((s for s in stations if best in stations[s]),
                    key=lambda s: number(stations[s][best], "skill") or 0.0)
    shown = ranked[:SHOWN_STATIONS] + ranked[-SHOWN_STATIONS:] if len(ranked) > 2 * SHOWN_STATIONS else ranked
    extremes = [[s, count(stations[s]["persistence"]["n"]), fixed(number(stations[s]["persistence"], "mae"))]
                + [percent(number(stations[s][m], "skill")) if m in stations[s] else "n/a" for m in trained]
                for s in shown]
    return "\n\n".join([
        markdown_table(["Model", "Stations beating persistence", "Median skill", "Worst", "Best"], summary),
        f"The {SHOWN_STATIONS} worst and {SHOWN_STATIONS} best stations by `{best}` skill:",
        markdown_table(["Station", "n", "`persistence` MAE"] + [f"`{m}` skill" for m in trained], extremes),
    ])


def coefficient_section(coefficients: list[dict]) -> str | None:
    """The pooled models side by side, largest effect first. Per-class models stay in the CSV."""
    pooled = [m for m in dict.fromkeys(r["model"] for r in coefficients) if "[" not in m]
    if not pooled:
        return None
    cell = {(r["model"], r["feature"]): r for r in coefficients}
    features = [r["feature"] for r in coefficients if r["model"] == pooled[0] and r["feature"] != "intercept"]
    lead = pooled[-1]       # sort by the last pooled model (huber when it ran)
    features.sort(key=lambda f: -abs(number(cell.get((lead, f), {}), "effect_per_std") or 0.0))

    def p_value(row: dict) -> str:
        p = number(row, "p_value")
        return "n/a" if p is None else "<0.001" if p < 0.001 else f"{p:.3f}"

    head, rows = ["Feature"], []
    for model in pooled:
        head += [f"`{model}` coefficient", f"`{model}` effect", f"`{model}` p-value"]
    for feature in features:
        row = [f"`{feature}`"]
        for model in pooled:
            r = cell.get((model, feature), {})
            coefficient = number(r, "coefficient")
            row += ["n/a" if coefficient is None else f"{coefficient:.3g}",
                    signed(number(r, "effect_per_std")), p_value(r)]
        rows.append(row)
    return markdown_table(head, rows)


def build_tables(results_dir: Path, set_name: str) -> str:
    """The markdown that goes between the markers."""
    metrics = read_csv(results_dir / "metrics.csv")
    if not metrics:
        raise SystemExit(f"no metrics.csv in {results_dir}")
    params = {r["setting"]: r["value"] for r in read_csv(results_dir / "params.csv")}
    models = list(dict.fromkeys(r["model"] for r in metrics))
    trained = [m for m in models if m not in UNTRAINED]
    written = write_wide_tables(metrics, set_name, models, results_dir / "tables")

    parts = ["## Run", run_section(params, results_dir),
             "## Models",
             markdown_table(["Model", "What it predicts"],
                            [[f"`{m}`", MODEL_NOTES.get(m, "")] for m in models], text_columns=2),
             "## Headline table",
             "Errors in m³/m³. Bias above 0 = predicts too wet. "
             "Skill = 1 − error / persistence error on the same rows; above 0 beats persistence.",
             headline_section(metrics, models)]

    breakdowns = [
        ("change", "Day", "By kind of day",
         "Grouped by what actually happened: the change from the newest known day was above +0.005 "
         "(wetting), below −0.005 (drying) or within ±0.005 (steady). Scoring only, never a feature.",
         ["steady", "drying", "wetting"]),
        ("season", "Season", "By season", None, ["DJF", "MAM", "JJA", "SON"]),
        ("month", "Month", "By month", None, None),
        ("network", "Network", "By network", None, None),
        ("climate_kg", "Class", "By climate class (Köppen-Geiger 2017)", None, None),
        ("year", "Year", "By year", None, None),
        ("strict_ok", "Exact lags present", "Rows both variants can predict, and rows only fill can",
         "true = exact lags 3 and 7 exist (the drop model's rows); false = at least one was borrowed.", None),
        ("max_age", "Oldest filled lag (days)", "By age of the filled lag", None, None),
    ]
    for group_by, label, title, note, order in breakdowns:
        section = breakdown_section(metrics, set_name, group_by, label, models, order)
        if section:
            parts += [f"## {title} ({set_name})"] + ([note] if note else []) + [section]

    section = station_section(metrics, set_name, trained)
    if section:
        parts += [f"## By station ({set_name})", section]

    section = coefficient_section(read_csv(results_dir / "coefficients.csv"))
    if section:
        parts += ["## Coefficients",
                  "Effect = coefficient × the feature's standard deviation on train: the change in the "
                  "predicted daily change, in m³/m³, for a typical swing of the feature. "
                  "Sorted by the last model's effect. Per-climate-class models are in `coefficients.csv`.",
                  section]

    classes = read_csv(results_dir / "climate_classes.csv")
    if classes:
        parts += ["## Climate classes in training",
                  markdown_table(["Class", "Train rows", "Train stations", "Model", "Train R² of the change"],
                                 [[r["climate_class"], count(r["train_rows"]), r["train_stations"], r["model"],
                                   fixed(number(r, "train_r2_of_delta"), 3)] for r in classes])]

    filled = [r for r in read_csv(results_dir / "imputation.csv") if (number(r, "train_null_share") or 0) > 0]
    if filled:
        parts += ["## Median fill",
                  markdown_table(["Feature", "Train median", "Share of train rows filled"],
                                 [[f"`{r['feature']}`", fixed(number(r, "train_median"), 2),
                                   f"{100 * number(r, 'train_null_share'):.2f}%"] for r in filled])]

    parts += ["## Files",
              markdown_table(["File", "Holds"], [
                  ["`metrics.csv`", "every model × breakdown: n, MAE, RMSE, R², bias, 90th percentile error, both skills"],
                  ["`coefficients.csv`", "per model and feature, including the per-class models"],
                  ["`climatology.csv`", "climate class × day of year: the climatology curves"],
                  ["`climate_classes.csv`, `imputation.csv`, `params.csv`", "class sizes, median fills, settings and runtime"],
                  ["`tables/`", ", ".join(f"`{name}`" for name in written)],
              ], text_columns=2)]
    if params.get("predictions_dir"):
        parts.append(f"Per-row predictions: `{params['predictions_dir']}`.")
    return "\n\n".join(parts)


def update_doc(doc: Path, tables: str) -> None:
    """Replace the text between the markers, or create the file with an empty findings section."""
    block = f"{START}\n\n{tables}\n\n{END}"
    if doc.exists() and START in doc.read_text() and END in doc.read_text():
        text = doc.read_text()
        before, rest = text.split(START, 1)
        after = rest.split(END, 1)[1]
        doc.write_text(before + block + after)
    elif doc.exists():
        raise SystemExit(f"{doc} exists but has no '{START}' ... '{END}' markers; add them or pick another --doc")
    else:
        doc.parent.mkdir(parents=True, exist_ok=True)
        doc.write_text(f"# Task #9: baselines\n\n## Findings\n\n- (write up here; this part is never overwritten)\n\n{block}\n")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("results_dir", type=Path, help="Folder with metrics.csv from jobs/train_linear.py.")
    parser.add_argument("--doc", type=Path, default=Path("doc/task9-results.md"),
                        help="Markdown file whose marked block is rewritten.")
    parser.add_argument("--set", dest="set_name", default="val",
                        help="Which scored set the breakdown tables show.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    update_doc(args.doc, build_tables(args.results_dir, args.set_name))
    print(f"wrote {args.doc} and {args.results_dir / 'tables'}/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
