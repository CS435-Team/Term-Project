"""Data audit: missing data, quality flags and coverage, written as CSV.

Runs locally on an extracted ISMN folder (for example ismn-data/colorado).
Reads every .stm file once and writes small CSV tables for the report's
tables and figures. Standard library only. Reads data, writes only CSVs.

Usage (from the Term-Project folder):
    python -m prep.data_audit DATA_DIR OUT_DIR [--years 2017 2026]
        [--networks SNOTEL USCRN] [--workers 8] [--limit-files 200] [--keep-excluded]

Example:
    python -m prep.data_audit ../ismn-data/colorado report/data/audit_colorado

Output files in OUT_DIR:
    audit_files.csv     one row per .stm file (sensor): rows, time step, gaps,
                        coverage, good-flag share, value range
    audit_stations.csv  one row per station: which variables it has, usable
                        coverage of the target soil moisture layer, climate
                        class, land cover, soil texture present or not
    audit_networks.csv  one row per network and variable: totals and medians
    audit_flags.csv     one row per network, variable and quality flag code
    audit_years.csv     one row per network, variable and year
    audit_summary.csv   a few headline numbers and the settings used

How the missing-data numbers are computed, per file
---------------------------------------------------
    step      = the most common gap between consecutive readings (minutes)
    a gap     = any jump larger than 1.5 x step
    missing   = sum over gaps of (jump / step - 1), rounded
    expected  = rows + missing
    coverage      = rows / expected          (share of expected readings present)
    good_coverage = good rows / expected     (share present AND flagged "G")

Limits to keep in mind:
- Coverage is measured between a file's first and last reading (or inside
  --years). Time before a sensor started or after it ended is not counted.
- A sensor that changed its time step mid-record is measured against the
  most common step only.
- Quality flags are comma-joined in the files ("D01,D02"). audit_flags.csv
  counts each code separately, so its shares can add up to more than 100%.
"""
from __future__ import annotations

import argparse
import csv
import os
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from multiprocessing import Pool
from pathlib import Path

from prep.networks import EXCLUDED_NETWORKS

# <CSE>_<Network>_<Station>_<var>_<from>_<to>_<sensor>_<start>_<end>.stm
STM_NAME_RE = re.compile(
    r"_(sm|ts|ta|p|sd|sweq|tsf|su)_(-?\d+\.\d+)_(-?\d+\.\d+)_(.+)_\d{8}_\d{8}\.stm$"
)
GOOD_FLAG = "G"
GAP_FACTOR = 1.5            # a jump larger than this many steps is a gap
TARGET_DEPTH_M = 0.05       # the proposal's target soil moisture layer
TARGET_TOLERANCE_M = 0.011  # depth_from <= 0.061 and depth_to >= 0.039 counts
MINUTES_PER_DAY = 1440


# --------------------------------------------------------------------------
# One file
# --------------------------------------------------------------------------
def audit_file(task: tuple) -> dict:
    """Read one .stm file once and return its audit numbers.

    task = (path, network, station, year_lo, year_hi); the years are 4-digit
    strings or None for "no year filter".
    """
    path, network, station, year_lo, year_hi = task
    name = os.path.basename(path)
    match = STM_NAME_RE.search(name)
    variable, depth_from, depth_to, sensor = (
        (match.group(1), float(match.group(2)), float(match.group(3)), match.group(4))
        if match else ("", None, None, "")
    )

    day_cache: dict[str, int] = {}     # "YYYY/MM/DD" -> minutes at midnight
    deltas: Counter = Counter()        # minutes between consecutive readings
    flags: Counter = Counter()         # raw flag string -> rows
    year_rows: Counter = Counter()
    year_good: Counter = Counter()
    n_rows = n_good = n_bad = 0
    first = last = prev = None
    v_min = v_max = None
    v_sum = 0.0
    lat = lon = elevation = None

    with open(path, "r", encoding="latin-1") as fh:
        header = fh.readline().split()
        try:   # CSE NETWORK STATION LAT LON ELEV DEPTH_FROM DEPTH_TO 'SENSOR'
            lat, lon, elevation = float(header[3]), float(header[4]), float(header[5])
        except (IndexError, ValueError):
            pass

        for line in fh:
            parts = line.split()   # date, time, value, ismn flag, provider flag
            if len(parts) < 4:
                if parts:
                    n_bad += 1
                continue
            day = parts[0]
            year = day[:4]
            if year_lo is not None and not (year_lo <= year <= year_hi):
                continue
            base = day_cache.get(day)
            try:
                if base is None:
                    base = date(int(year), int(day[5:7]), int(day[8:10])).toordinal() * MINUTES_PER_DAY
                    day_cache[day] = base
                clock = parts[1]
                minute = base + int(clock[0:2]) * 60 + int(clock[3:5])
            except ValueError:
                n_bad += 1
                continue

            n_rows += 1
            year_rows[year] += 1
            if prev is not None:
                deltas[minute - prev] += 1
            prev = minute
            if first is None or minute < first:
                first = minute
            if last is None or minute > last:
                last = minute

            flag = parts[3]
            flags[flag] += 1
            if flag == GOOD_FLAG:
                n_good += 1
                year_good[year] += 1
                try:
                    value = float(parts[2])
                except ValueError:
                    continue
                v_sum += value
                if v_min is None or value < v_min:
                    v_min = value
                if v_max is None or value > v_max:
                    v_max = value

    # ---- gaps and coverage, from the histogram of time jumps ----
    positive = {d: c for d, c in deltas.items() if d > 0}
    step = max(positive, key=positive.get) if positive else None
    n_duplicates = deltas.get(0, 0)
    n_out_of_order = sum(c for d, c in deltas.items() if d < 0)
    n_gaps = n_missing = longest_gap = 0
    if step:
        for jump, count in positive.items():
            if jump > GAP_FACTOR * step:
                n_gaps += count
                n_missing += (round(jump / step) - 1) * count
                longest_gap = max(longest_gap, jump)
    distinct_rows = n_rows - n_duplicates
    expected = distinct_rows + n_missing
    coverage = distinct_rows / expected if expected else None
    good_coverage = min(n_good / expected, 1.0) if expected else None

    return {
        "network": network, "station": station, "file": name,
        "variable": variable, "depth_from": depth_from, "depth_to": depth_to,
        "sensor": sensor, "latitude": lat, "longitude": lon, "elevation": elevation,
        "file_bytes": os.path.getsize(path),
        "rows": n_rows, "bad_lines": n_bad,
        "first": first, "last": last,
        "step_minutes": step,
        "gaps": n_gaps, "missing_rows": n_missing, "longest_gap_hours":
            round(longest_gap / 60, 1) if longest_gap else 0,
        "duplicates": n_duplicates, "out_of_order": n_out_of_order,
        "expected_rows": expected, "coverage": coverage,
        "good_rows": n_good, "good_share": n_good / n_rows if n_rows else None,
        "good_coverage": good_coverage,
        "good_min": v_min, "good_max": v_max,
        "good_mean": v_sum / n_good if n_good else None,
        "flags": dict(flags), "year_rows": dict(year_rows), "year_good": dict(year_good),
    }


# --------------------------------------------------------------------------
# Finding files and static metadata
# --------------------------------------------------------------------------
def list_tasks(data_dir: Path, networks: set[str] | None, keep_excluded: bool,
               years: tuple[int, int] | None) -> list[tuple]:
    """One task per .stm file under data_dir/<Network>/<Station>/."""
    lo, hi = (str(years[0]), str(years[1])) if years else (None, None)
    tasks = []
    for network_dir in sorted(p for p in data_dir.iterdir() if p.is_dir()):
        network = network_dir.name
        if network == "python_metadata":
            continue
        if networks and network not in networks:
            continue
        if not keep_excluded and network in EXCLUDED_NETWORKS:
            continue
        for station_dir in sorted(p for p in network_dir.iterdir() if p.is_dir()):
            for stm in sorted(station_dir.glob("*.stm")):
                tasks.append((str(stm), network, station_dir.name, lo, hi))
    return tasks


def read_static(station_dir: Path) -> dict:
    """Climate class, land cover and soil texture presence from the static csv."""
    out = {"climate_kg_2007": "", "climate_kg_2017": "", "landcover_2010": "",
           "has_soil_texture": False, "has_static_file": False}
    files = sorted(station_dir.glob("*_static_variables.csv"))
    if not files:
        return out
    out["has_static_file"] = True
    with open(files[0], "r", encoding="latin-1", newline="") as fh:
        reader = csv.DictReader(fh, delimiter=";")
        if not reader.fieldnames or "quantity_name" not in reader.fieldnames:
            return out   # a file without a header row; leave the fields blank
        for row in reader:
            quantity = (row.get("quantity_name") or "").strip()
            source = (row.get("quantity_source_name") or "").strip()
            value = (row.get("value") or "").strip()
            if quantity == "climate classification" and source == "koeppen_geiger_2007":
                out["climate_kg_2007"] = value
            elif quantity == "climate classification" and source == "koeppen_geiger_2017":
                out["climate_kg_2017"] = value
            elif quantity == "land cover classification" and source == "CCI_landcover_2010":
                out["landcover_2010"] = value
            elif quantity in ("clay fraction", "sand fraction", "silt fraction") and value:
                out["has_soil_texture"] = True
    return out


def is_target_layer(row: dict) -> bool:
    """Soil moisture sensor at, or spanning, the 0.05 m target layer."""
    if row["variable"] != "sm" or row["depth_from"] is None:
        return False
    return (row["depth_from"] <= TARGET_DEPTH_M + TARGET_TOLERANCE_M
            and row["depth_to"] >= TARGET_DEPTH_M - TARGET_TOLERANCE_M)


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------
def to_timestamp(minutes: int | None) -> str:
    """Minutes on the audit clock -> 'YYYY-MM-DD HH:MM' (UTC)."""
    if minutes is None:
        return ""
    moment = datetime.fromordinal(minutes // MINUTES_PER_DAY) + timedelta(minutes=minutes % MINUTES_PER_DAY)
    return moment.strftime("%Y-%m-%d %H:%M")


def fmt(value, digits: int = 4):
    """Blank for missing, rounded for floats, unchanged otherwise."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, float):
        return round(value, digits)
    return value


def median(values) -> float | None:
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def share(part: int, whole: int) -> float | None:
    return part / whole if whole else None


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([fmt(row.get(c)) for c in columns])
    print(f"  wrote {path} ({len(rows):,} rows)")


# --------------------------------------------------------------------------
# Tables
# --------------------------------------------------------------------------
FILE_COLUMNS = [
    "network", "station", "variable", "depth_from", "depth_to", "sensor",
    "latitude", "longitude", "elevation", "file_bytes", "rows", "bad_lines",
    "first", "last", "step_minutes", "expected_rows", "missing_rows", "gaps",
    "longest_gap_hours", "duplicates", "out_of_order", "coverage",
    "good_rows", "good_share", "good_coverage",
    "good_min", "good_max", "good_mean", "file",
]


def file_table(results: list[dict]) -> list[dict]:
    rows = []
    for r in sorted(results, key=lambda r: (r["network"], r["station"], r["file"])):
        row = dict(r)
        row["first"], row["last"] = to_timestamp(r["first"]), to_timestamp(r["last"])
        rows.append(row)
    return rows


STATION_COLUMNS = [
    "network", "station", "latitude", "longitude", "elevation", "files",
    "variables", "has_sm_target", "has_ts", "has_ta", "has_p", "has_snow",
    "rows", "good_rows", "good_share", "first", "last",
    "sm_target_coverage", "sm_target_good_coverage",
    "climate_kg_2007", "climate_kg_2017", "landcover_2010",
    "has_soil_texture", "has_static_file",
]


def station_table(results: list[dict], data_dir: Path) -> list[dict]:
    """One row per station. Target-layer coverage is the station's best sensor."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in results:
        groups[(r["network"], r["station"])].append(r)
    rows = []
    for (network, station), files in sorted(groups.items()):
        variables = sorted({f["variable"] for f in files if f["variable"]})
        target = [f for f in files if is_target_layer(f) and f["rows"]]
        rows_total = sum(f["rows"] for f in files)
        good_total = sum(f["good_rows"] for f in files)
        firsts = [f["first"] for f in files if f["first"] is not None]
        lasts = [f["last"] for f in files if f["last"] is not None]
        with_position = next((f for f in files if f["latitude"] is not None), files[0])
        row = {
            "network": network, "station": station,
            "latitude": with_position["latitude"], "longitude": with_position["longitude"],
            "elevation": with_position["elevation"],
            "files": len(files), "variables": " ".join(variables),
            "has_sm_target": bool(target),
            "has_ts": "ts" in variables, "has_ta": "ta" in variables,
            "has_p": "p" in variables,
            "has_snow": "sd" in variables or "sweq" in variables,
            "rows": rows_total, "good_rows": good_total,
            "good_share": share(good_total, rows_total),
            "first": to_timestamp(min(firsts)) if firsts else "",
            "last": to_timestamp(max(lasts)) if lasts else "",
            "sm_target_coverage": max((f["coverage"] or 0.0 for f in target), default=None),
            "sm_target_good_coverage": max((f["good_coverage"] or 0.0 for f in target), default=None),
        }
        row.update(read_static(data_dir / network / station))
        rows.append(row)
    return rows


NETWORK_COLUMNS = [
    "network", "variable", "stations", "files", "rows", "good_rows", "good_share",
    "missing_rows", "missing_share", "median_step_minutes", "median_coverage",
    "median_good_coverage", "first", "last",
]


def network_table(results: list[dict]) -> list[dict]:
    """One row per network and variable, plus an ALL row per variable."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in results:
        groups[(r["network"], r["variable"])].append(r)
        groups[("ALL", r["variable"])].append(r)
    rows = []
    for (network, variable), files in sorted(groups.items()):
        rows_total = sum(f["rows"] for f in files)
        good_total = sum(f["good_rows"] for f in files)
        missing = sum(f["missing_rows"] for f in files)
        expected = sum(f["expected_rows"] for f in files)
        firsts = [f["first"] for f in files if f["first"] is not None]
        lasts = [f["last"] for f in files if f["last"] is not None]
        rows.append({
            "network": network, "variable": variable,
            "stations": len({(f["network"], f["station"]) for f in files}),
            "files": len(files), "rows": rows_total, "good_rows": good_total,
            "good_share": share(good_total, rows_total),
            "missing_rows": missing, "missing_share": share(missing, expected),
            "median_step_minutes": median(f["step_minutes"] for f in files),
            "median_coverage": median(f["coverage"] for f in files),
            "median_good_coverage": median(f["good_coverage"] for f in files),
            "first": to_timestamp(min(firsts)) if firsts else "",
            "last": to_timestamp(max(lasts)) if lasts else "",
        })
    return rows


FLAG_COLUMNS = ["network", "variable", "flag", "rows", "share_of_rows"]


def flag_table(results: list[dict]) -> list[dict]:
    """One row per network, variable and flag code (codes counted separately)."""
    counts: dict[tuple, Counter] = defaultdict(Counter)
    totals: Counter = Counter()
    for r in results:
        for key in ((r["network"], r["variable"]), ("ALL", r["variable"])):
            totals[key] += r["rows"]
            for raw, n in r["flags"].items():
                for code in raw.split(","):
                    counts[key][code] += n
    rows = []
    for (network, variable), codes in sorted(counts.items()):
        for code, n in sorted(codes.items(), key=lambda item: -item[1]):
            rows.append({"network": network, "variable": variable, "flag": code,
                         "rows": n, "share_of_rows": share(n, totals[(network, variable)])})
    return rows


YEAR_COLUMNS = ["network", "variable", "year", "stations", "files", "rows",
                "good_rows", "good_share"]


def year_table(results: list[dict]) -> list[dict]:
    """One row per network, variable and year."""
    rows_by: Counter = Counter()
    good_by: Counter = Counter()
    files_by: Counter = Counter()
    stations_by: dict[tuple, set] = defaultdict(set)
    for r in results:
        for year, n in r["year_rows"].items():
            for network in (r["network"], "ALL"):
                key = (network, r["variable"], year)
                rows_by[key] += n
                good_by[key] += r["year_good"].get(year, 0)
                files_by[key] += 1
                stations_by[key].add((r["network"], r["station"]))
    return [{"network": k[0], "variable": k[1], "year": k[2],
             "stations": len(stations_by[k]), "files": files_by[k],
             "rows": rows_by[k], "good_rows": good_by[k],
             "good_share": share(good_by[k], rows_by[k])}
            for k in sorted(rows_by)]


def summary_table(results: list[dict], stations: list[dict], args) -> list[dict]:
    rows_total = sum(r["rows"] for r in results)
    good_total = sum(r["good_rows"] for r in results)
    missing = sum(r["missing_rows"] for r in results)
    expected = sum(r["expected_rows"] for r in results)
    items = [
        ("data_dir", str(args.data_dir)),
        ("years", f"{args.years[0]}-{args.years[1]}" if args.years else "all"),
        ("networks", len({r["network"] for r in results})),
        ("stations", len(stations)),
        ("files", len(results)),
        ("files_with_no_rows", sum(1 for r in results if not r["rows"])),
        ("rows", rows_total),
        ("good_rows", good_total),
        ("good_share", share(good_total, rows_total)),
        ("missing_rows", missing),
        ("missing_share", share(missing, expected)),
        ("bad_lines", sum(r["bad_lines"] for r in results)),
        ("duplicate_timestamps", sum(r["duplicates"] for r in results)),
        ("stations_with_sm_target", sum(1 for s in stations if s["has_sm_target"])),
        ("stations_with_precipitation", sum(1 for s in stations if s["has_p"])),
        ("stations_with_air_temperature", sum(1 for s in stations if s["has_ta"])),
        ("stations_with_soil_temperature", sum(1 for s in stations if s["has_ts"])),
        ("stations_without_climate_class", sum(1 for s in stations if not s["climate_kg_2007"])),
        ("stations_without_soil_texture", sum(1 for s in stations if not s["has_soil_texture"])),
    ]
    return [{"metric": name, "value": value} for name, value in items]


# --------------------------------------------------------------------------
# Command line
# --------------------------------------------------------------------------
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("data_dir", type=Path,
                        help="Extracted ISMN folder: <Network>/<Station>/*.stm")
    parser.add_argument("out_dir", type=Path, help="Folder for the CSV files.")
    parser.add_argument("--years", type=int, nargs=2, metavar=("FIRST", "LAST"),
                        help="Only count readings in these years, inclusive.")
    parser.add_argument("--networks", nargs="+", default=None,
                        help="Only these networks, e.g. SNOTEL USCRN.")
    parser.add_argument("--keep-excluded", action="store_true",
                        help="Also audit the networks on the exclusion list.")
    parser.add_argument("--workers", type=int, default=os.cpu_count() or 1,
                        help="Parallel processes (default: all cores).")
    parser.add_argument("--limit-files", type=int, default=None,
                        help="Audit only the first N files: a quick trial run.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    data_dir: Path = args.data_dir.resolve()
    if not data_dir.is_dir():
        print(f"error: data folder not found: {data_dir}", file=sys.stderr)
        return 1
    if args.years and args.years[0] > args.years[1]:
        print("error: --years FIRST must not be after LAST", file=sys.stderr)
        return 1

    tasks = list_tasks(data_dir, set(args.networks) if args.networks else None,
                       args.keep_excluded, tuple(args.years) if args.years else None)
    if args.limit_files:
        tasks = tasks[:args.limit_files]
    if not tasks:
        print("error: no .stm files found", file=sys.stderr)
        return 1
    print(f"Auditing {len(tasks):,} files under {data_dir} with {args.workers} workers ...")

    results: list[dict] = []
    with Pool(processes=max(1, args.workers)) as pool:
        for done, result in enumerate(pool.imap_unordered(audit_file, tasks, chunksize=8), 1):
            results.append(result)
            if done % 500 == 0 or done == len(tasks):
                print(f"  {done:,} / {len(tasks):,} files", file=sys.stderr)

    out_dir: Path = args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stations = station_table(results, data_dir)
    write_csv(out_dir / "audit_files.csv", FILE_COLUMNS, file_table(results))
    write_csv(out_dir / "audit_stations.csv", STATION_COLUMNS, stations)
    write_csv(out_dir / "audit_networks.csv", NETWORK_COLUMNS, network_table(results))
    write_csv(out_dir / "audit_flags.csv", FLAG_COLUMNS, flag_table(results))
    write_csv(out_dir / "audit_years.csv", YEAR_COLUMNS, year_table(results))
    write_csv(out_dir / "audit_summary.csv", ["metric", "value"],
              summary_table(results, stations, args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
