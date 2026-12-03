"""Stage 1: build the sensor-file manifest by scanning the extracted archive.

Runs locally (pandas, single node). Standard library plus pandas; the ismn
package is NOT needed: everything comes from the file names, the first line
of each station's files and the station's static_variables.csv.

One manifest row per .stm file: where it is (file_path), what it measures
(network, station, variable, depth, instrument), where the station is
(latitude, longitude, elevation) and the static site metadata ISMN attaches
(climate class, land cover, soil fractions). Spark joins the parsed rows to
this table on `file_path`, so it never has to parse filenames or header lines.

Outputs
-------
MANIFEST_OUT            one row per .stm file
<folder>/stations.csv   one row per station: the keys, the coordinates and
                        the static columns. build_features.py reads this.

Where each column comes from
----------------------------
file_path     "<Network>/<Station>/<file>.stm", from the folder names
network       the network FOLDER name (PBO_H2O, although its files say PBO-H2O)
station       the station FOLDER name (Cascade#2; the header says Cascade_#2)
variable      short code in the file name: sm ts ta p sd sweq tsf su
depth_from/to metres, from the file name (negative = above ground)
instrument    sensor name in the file name
latitude, longitude, elevation   first line of the station's first file
climate_kg    Koeppen-Geiger class, 2017 map, else the 2007 map
landcover     ESA CCI land cover class, 2010 map
clay/sand/silt_fraction   % weight, top soil layer (depth_from = 0)

Scoping
-------
The manifest is also where the dataset is scoped. Every row is labelled with
    hemisphere   north | south
    region       colorado | four_corners | conus | north_america | other
    depth_layer  nominal soil layer in metres, null for non-soil sensors
and the optional filters below keep only the rows inside a scope. A scoped
manifest plus its station list defines what gets uploaded and parsed.

Regions are nested (colorado is inside four_corners is inside conus ...), so
the `region` column holds the MOST SPECIFIC label and a scope is a set of
labels: see REGION_INCLUDES.

Depth layers
------------
A soil sensor measuring from depth_from to depth_to belongs to nominal layer L
when   depth_from - tolerance <= L <= depth_to + tolerance.
A point sensor (from = to) matches at most one layer: SNOTEL's 0.0508 m and
USCRN's 0.05 m both give 0.05. A sensor that spans several layers (COSMOS,
PBO_H2O: 0.00-0.05 m and deeper) gets the SHALLOWEST one, so surface-down
sensors count for the 0.05 m target. This is the same test as
is_target_layer() in data_audit.py, so the audit and the pipeline agree on
which stations have a target sensor.

Usage:
    python -m prep.build_manifest DATA_DIR MANIFEST_OUT
        [--region {colorado,four_corners,conus,north_america}]
        [--hemisphere {north,south}]
        [--networks SNOTEL USCRN] [--depth-layers 0.05]
        [--station-list STATIONS_OUT]
"""
from __future__ import annotations

import argparse
import csv
import re
from pathlib import Path

import pandas as pd

# Region boxes and labels live in prep/regions.py (shared with subset_region.py).
from prep.regions import (
    HEMISPHERES,
    REGION_INCLUDES,
    REGIONS,
    hemisphere_of,
    region_of,
)
# Networks we leave out, with the reason for each.
from prep.networks import EXCLUDED_NETWORKS

# <CSE>_<Network>_<Station>_<var>_<from>_<to>_<sensor>_<start>_<end>.stm
# (the same pattern as data_audit.py)
STM_NAME_RE = re.compile(
    r"_(sm|ts|ta|p|sd|sweq|tsf|su)_(-?\d+\.\d+)_(-?\d+\.\d+)_(.+)_\d{8}_\d{8}\.stm$"
)

# ---------------------------------------------------------------------------
# Depth
# ---------------------------------------------------------------------------
# Nominal layers used to line up sensors across networks, e.g. SNOTEL's
# 0.0508 m and USCRN's 0.05 m both belong to the 0.05 layer.
NOMINAL_LAYERS_M: tuple[float, ...] = (0.05, 0.10, 0.20, 0.50, 1.00)
DEPTH_TOLERANCE_M = 0.011      # as TARGET_TOLERANCE_M in data_audit.py

# Depth scoping only makes sense for sensors in the soil. Air temperature
# (depth -2.0 = 2 m above ground), precipitation and the snow variables must
# survive a depth filter, otherwise the predictors disappear.
SOIL_VARIABLES: tuple[str, ...] = ("sm", "ts", "su")

STATIC_COLUMNS = ["climate_kg", "landcover",
                  "clay_fraction", "sand_fraction", "silt_fraction"]
STATION_COLUMNS = ["network", "station", "latitude", "longitude", "elevation",
                   "hemisphere", "region"] + STATIC_COLUMNS
MANIFEST_COLUMNS = ["file_path", "network", "station", "variable",
                    "depth_from", "depth_to", "depth_layer", "instrument",
                    "latitude", "longitude", "elevation",
                    "hemisphere", "region"] + STATIC_COLUMNS
REQUIRED_COLUMNS = ["network", "station", "variable", "latitude", "longitude",
                    "region", "hemisphere"]


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------
def read_header(stm_path: Path) -> tuple[float | None, float | None, float | None]:
    """(latitude, longitude, elevation) from the first line of one .stm file.

    Header: CSE NETWORK STATION LAT LON ELEV DEPTH_FROM DEPTH_TO 'SENSOR'
    """
    with open(stm_path, "r", encoding="latin-1") as handle:
        tokens = handle.readline().split()
    try:
        return float(tokens[3]), float(tokens[4]), float(tokens[5])
    except (IndexError, ValueError):
        return None, None, None


def read_static(station_dir: Path) -> dict:
    """Climate class, land cover and top-layer soil fractions of one station.

    Missing file, missing header row or missing quantity: the field stays None.
    """
    out: dict = {name: None for name in STATIC_COLUMNS}
    files = sorted(station_dir.glob("*_static_variables.csv"))
    if not files:
        return out
    climate: dict[str, str] = {}
    with open(files[0], "r", encoding="latin-1", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=";")
        if not reader.fieldnames or "quantity_name" not in reader.fieldnames:
            return out
        for row in reader:
            quantity = (row.get("quantity_name") or "").strip()
            source = (row.get("quantity_source_name") or "").strip()
            value = (row.get("value") or "").strip()
            if not value:
                continue
            if quantity == "climate classification":
                climate[source] = value
            elif quantity == "land cover classification" and source == "CCI_landcover_2010":
                out["landcover"] = value
            elif quantity in ("clay fraction", "sand fraction", "silt fraction"):
                column = quantity.replace(" ", "_")
                try:
                    top_layer = float((row.get("depth_from[m]") or "").strip() or "nan") == 0.0
                    number = float(value)
                except ValueError:
                    continue
                if top_layer and out[column] is None:
                    out[column] = number
    out["climate_kg"] = climate.get("koeppen_geiger_2017") or climate.get("koeppen_geiger_2007")
    return out


def scan_files(data_dir: Path) -> pd.DataFrame:
    """One row per .stm file under data_dir/<Network>/<Station>/.

    Reads only the first line of ONE file per station (for the coordinates)
    and the station's static csv, so it takes seconds, not minutes.
    Files whose name does not match STM_NAME_RE are counted and skipped.
    """
    rows: list[dict] = []
    unmatched = 0
    for network_dir in sorted(p for p in data_dir.iterdir() if p.is_dir()):
        if network_dir.name == "python_metadata":
            continue
        for station_dir in sorted(p for p in network_dir.iterdir() if p.is_dir()):
            files = sorted(station_dir.glob("*.stm"))
            if not files:
                continue
            latitude, longitude, elevation = read_header(files[0])
            static = read_static(station_dir)
            for stm in files:
                match = STM_NAME_RE.search(stm.name)
                if not match:
                    unmatched += 1
                    continue
                rows.append({
                    "file_path": f"{network_dir.name}/{station_dir.name}/{stm.name}",
                    "network": network_dir.name,
                    "station": station_dir.name,
                    "variable": match.group(1),
                    "depth_from": float(match.group(2)),
                    "depth_to": float(match.group(3)),
                    "instrument": match.group(4),
                    "latitude": latitude,
                    "longitude": longitude,
                    "elevation": elevation,
                    **static,
                })
    if unmatched:
        print(f"warning: {unmatched} .stm files with an unexpected name were skipped")
    if not rows:
        raise SystemExit(f"error: no .stm files found under {data_dir}")
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Label
# ---------------------------------------------------------------------------
def add_region_columns(manifest: pd.DataFrame) -> pd.DataFrame:
    """Add `hemisphere` and `region` columns from latitude / longitude.

    hemisphere : "north" if latitude >= 0 else "south".
    region     : regions.region_of(), the most specific region that contains
                 the station (box AND outlines), so a Colorado station is
                 "colorado", not "four_corners" or "conus".

    Labelled per station, not per file, so all files of a station get the
    same labels. Stations without coordinates are dropped and reported.
    """
    stations = manifest[["network", "station", "latitude", "longitude"]].drop_duplicates(
        ["network", "station"])
    located = stations.dropna(subset=["latitude", "longitude"]).copy()
    if len(located) < len(stations):
        print(f"warning: {len(stations) - len(located)} stations without coordinates were dropped")
    located["hemisphere"] = [hemisphere_of(lat) for lat in located["latitude"]]
    located["region"] = [region_of(lat, lon)
                         for lat, lon in zip(located["latitude"], located["longitude"])]
    return manifest.merge(located[["network", "station", "hemisphere", "region"]],
                          on=["network", "station"], how="inner")


def layer_of(depth_from: float, depth_to: float,
             layers: tuple[float, ...] = NOMINAL_LAYERS_M,
             tolerance: float = DEPTH_TOLERANCE_M) -> float | None:
    """The shallowest nominal layer the sensor covers, or None. See the module docstring."""
    for layer in sorted(layers):
        if depth_from - tolerance <= layer <= depth_to + tolerance:
            return layer
    return None


def add_depth_layer(manifest: pd.DataFrame,
                    layers: tuple[float, ...] = NOMINAL_LAYERS_M,
                    tolerance: float = DEPTH_TOLERANCE_M) -> pd.DataFrame:
    """Add a `depth_layer` column: the nominal layer each soil sensor belongs to.

    - Only rows whose variable is in SOIL_VARIABLES get a layer.
    - A soil sensor that covers no layer gets a null layer and is reported,
      not dropped here.
    """
    manifest = manifest.copy()
    is_soil = manifest["variable"].isin(SOIL_VARIABLES)
    manifest["depth_layer"] = [
        layer_of(lo, hi, layers, tolerance) if soil else None
        for soil, lo, hi in zip(is_soil, manifest["depth_from"], manifest["depth_to"])]
    manifest["depth_layer"] = manifest["depth_layer"].astype("float64")
    without = int((is_soil & manifest["depth_layer"].isna()).sum())
    print(f"soil sensor files: {int(is_soil.sum()):,}, of which {without:,} match no nominal layer")
    return manifest


# ---------------------------------------------------------------------------
# Scope
# ---------------------------------------------------------------------------
def filter_scope(manifest: pd.DataFrame,
                 region: str | None = None,
                 hemisphere: str | None = None,
                 networks: tuple[str, ...] | None = None,
                 depth_layers: tuple[float, ...] | None = None,
                 keep_excluded: bool = False) -> pd.DataFrame:
    """Keep only the manifest rows inside the requested scope.

    Every argument is optional and they combine with AND. None = no filter.

    region       : keep rows whose `region` label is in REGION_INCLUDES[region].
    hemisphere   : keep rows with that `hemisphere`.
    networks     : keep rows whose `network` is listed, e.g. ("SNOTEL", "USCRN").
    keep_excluded: by default, rows of networks in EXCLUDED_NETWORKS (ICN,
                   IOWA, AWDN, FLUXNET-AMERIFLUX) are dropped first, whatever
                   the other arguments say. True keeps them.
    depth_layers : for SOIL_VARIABLES rows keep only these `depth_layer`
                   values; rows of every other variable are kept regardless.

    Returns a copy; the full manifest is never changed.
    """
    keep = pd.Series(True, index=manifest.index)
    if not keep_excluded:
        keep &= ~manifest["network"].isin(EXCLUDED_NETWORKS)
    if region is not None:
        keep &= manifest["region"].isin(REGION_INCLUDES[region])
    if hemisphere is not None:
        keep &= manifest["hemisphere"] == hemisphere
    if networks is not None:
        keep &= manifest["network"].isin(networks)
    if depth_layers is not None:
        is_soil = manifest["variable"].isin(SOIL_VARIABLES)
        in_layers = pd.Series(False, index=manifest.index)
        for layer in depth_layers:                      # floats: compare with a tolerance
            in_layers |= (manifest["depth_layer"] - layer).abs() < 1e-6
        keep &= ~is_soil | in_layers
    return manifest[keep].copy()


def summarize_scope(manifest: pd.DataFrame) -> pd.DataFrame:
    """Counts for the report: stations and files per region, network and variable."""
    station_key = manifest["network"] + "/" + manifest["station"]
    return (manifest.assign(station_key=station_key)
            .groupby(["region", "network", "variable"])
            .agg(stations=("station_key", "nunique"), files=("file_path", "size"))
            .reset_index())


def station_dirs(manifest: pd.DataFrame) -> list[str]:
    """Distinct "<Network>/<Station>" folders in the manifest, sorted.

    This is the list of folders to upload for a scope. Taken from the first
    two components of `file_path`, so it always matches what is on disk.
    """
    return sorted({path.rsplit("/", 1)[0] for path in manifest["file_path"]})


def station_table(manifest: pd.DataFrame) -> pd.DataFrame:
    """One row per station with STATION_COLUMNS (the first file's values)."""
    return (manifest[STATION_COLUMNS].drop_duplicates(["network", "station"])
            .sort_values(["network", "station"]).reset_index(drop=True))


# ---------------------------------------------------------------------------
# Check and write
# ---------------------------------------------------------------------------
def validate_manifest(manifest: pd.DataFrame, data_dir: Path) -> None:
    """Fail loudly if the manifest cannot serve as a join table.

    Checks
    ------
    - There is at least one row.
    - `file_path` is unique and relative ("<Network>/<Station>/<file>.stm").
    - Every file_path exists under data_dir.
    - Required columns are present and non-null: network, station, variable,
      latitude, longitude, region, hemisphere.
    - Every station has exactly one region and one hemisphere.
    """
    problems: list[str] = []
    if manifest.empty:
        raise SystemExit("error: the scope left no files in the manifest")
    if manifest["file_path"].duplicated().any():
        problems.append("file_path is not unique")
    if manifest["file_path"].str.startswith("/").any() or \
            (manifest["file_path"].str.count("/") != 2).any():
        problems.append("file_path is not of the form <Network>/<Station>/<file>.stm")
    missing = [path for path in manifest["file_path"] if not (data_dir / path).is_file()]
    if missing:
        problems.append(f"{len(missing)} files are not under {data_dir}, e.g. {missing[0]}")
    for column in REQUIRED_COLUMNS:
        if column not in manifest.columns:
            problems.append(f"column {column} is missing")
        elif manifest[column].isna().any():
            problems.append(f"column {column} has {int(manifest[column].isna().sum())} nulls")
    labels = manifest.groupby(["network", "station"])[["region", "hemisphere"]].nunique()
    if (labels > 1).any().any():
        problems.append("a station has more than one region or hemisphere")
    if problems:
        raise SystemExit("error: manifest failed validation:\n  " + "\n  ".join(problems))


def write_manifest(manifest: pd.DataFrame, out_path: Path) -> None:
    """Write the manifest as a single csv (small: one row per sensor file)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    manifest[MANIFEST_COLUMNS].to_csv(out_path, index=False)


def write_station_list(dirs: list[str], out_path: Path) -> None:
    """Write one "<Network>/<Station>" folder per line."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("".join(f"{folder}\n" for folder in dirs))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("data_dir", type=Path,
                        help="Extracted archive root (contains network folders).")
    parser.add_argument("manifest_out", type=Path,
                        help="Where to write the manifest csv (outside the repo).")
    parser.add_argument("--parallel", action="store_true",
                        help="Ignored. Kept so older commands still run.")

    scope = parser.add_argument_group("scope (all optional, combined with AND)")
    scope.add_argument("--region", choices=sorted(REGIONS), default=None,
                       help="Keep only stations inside this region.")
    scope.add_argument("--hemisphere", choices=HEMISPHERES, default=None,
                       help="Keep only stations in this hemisphere.")
    scope.add_argument("--networks", nargs="+", default=None,
                       help="Keep only these networks, e.g. SNOTEL USCRN.")
    scope.add_argument("--depth-layers", nargs="+", type=float, default=None,
                       help="Keep only these nominal soil layers in metres, "
                            "e.g. 0.05. Non-soil variables are always kept.")
    scope.add_argument("--keep-excluded", action="store_true",
                       help="Keep the networks on the exclusion list "
                            "(prep/networks.py). Default: drop them.")
    parser.add_argument("--station-list", type=Path, default=None,
                        help="Also write the scoped <Network>/<Station> folders "
                             "here, one per line (the upload list).")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    manifest = scan_files(args.data_dir)
    manifest = add_region_columns(manifest)
    manifest = add_depth_layer(manifest)

    manifest = filter_scope(
        manifest,
        region=args.region,
        hemisphere=args.hemisphere,
        networks=tuple(args.networks) if args.networks else None,
        depth_layers=tuple(args.depth_layers) if args.depth_layers else None,
        keep_excluded=args.keep_excluded,
    )

    validate_manifest(manifest, args.data_dir)
    with pd.option_context("display.max_rows", None, "display.width", 120):
        print(summarize_scope(manifest).to_string(index=False))

    write_manifest(manifest, args.manifest_out)
    print(f"Wrote {len(manifest)} manifest rows to {args.manifest_out}")

    stations = station_table(manifest)
    stations_out = args.manifest_out.parent / "stations.csv"
    stations.to_csv(stations_out, index=False)
    print(f"Wrote {len(stations)} stations to {stations_out}")

    if args.station_list:
        dirs = station_dirs(manifest)
        write_station_list(dirs, args.station_list)
        print(f"Wrote {len(dirs)} station folders to {args.station_list}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
