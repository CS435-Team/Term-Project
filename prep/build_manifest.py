"""Stage 1: build the sensor-file manifest with the ismn package.

Runs locally (pandas, single node). Needs the sister tool installed:
    pip install -e ../ismn

One manifest row per .stm file: where it is (file_path), what it measures
(network, station, variable, depth, instrument), where the station is
(latitude, longitude, elevation) and the static site metadata ISMN attaches
(climate_KG, lc_2010, soil fractions, ...). Spark joins the parsed rows to
this table on `file_path`, so it never has to parse filenames or header lines.

Scoping
-------
The manifest is also where the dataset is scoped. Every row is labelled with
    hemisphere   north | south
    region       colorado | conus | north_america | other   (most specific)
    depth_layer  nominal soil layer in metres, null for non-soil sensors
and the optional filters below keep only the rows inside a scope. A scoped
manifest plus its station list defines what gets uploaded and parsed.

Regions are nested (colorado is inside conus is inside north_america), so the
`region` column holds the MOST SPECIFIC label and a scope is a set of labels:
see REGION_INCLUDES.

Usage:
    python -m prep.build_manifest DATA_DIR MANIFEST_OUT [--parallel]
        [--region {colorado,conus,north_america}] [--hemisphere {north,south}]
        [--networks SNOTEL USCRN] [--depth-layers 0.05]
        [--station-list STATIONS_OUT]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

# Region boxes and labels live in prep/regions.py (shared with subset_region.py).
from prep.regions import (  # noqa: F401  (used once the TODOs are filled in)
    BBox,
    HEMISPHERES,
    REGION_INCLUDES,
    REGION_ORDER,
    REGION_OTHER,
    REGIONS,
)
# Networks we leave out, with the reason for each.
from prep.networks import EXCLUDED_NETWORKS  # noqa: F401  (used once the TODOs are filled in)

# ---------------------------------------------------------------------------
# Depth
# ---------------------------------------------------------------------------
# Nominal layers used to line up sensors across networks, e.g. SNOTEL's
# 0.0508 m and USCRN's 0.05 m both belong to the 0.05 layer.
# TODO: confirm against the depths present in the scoped manifest.
NOMINAL_LAYERS_M: tuple[float, ...] = (0.05, 0.10, 0.20, 0.50, 1.00)
DEPTH_TOLERANCE_M = 0.01

# Depth scoping only makes sense for sensors in the soil. Air temperature
# (depth -2.0 = 2 m above ground), precipitation and the snow variables must
# survive a depth filter, otherwise the predictors disappear.
SOIL_VARIABLES: tuple[str, ...] = ("soil_moisture", "soil_temperature",
                                   "soil_suction")


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------
def collect_metadata(data_dir: Path, parallel: bool = False) -> Path:
    """Run the ismn metadata collection and return the path of the csv it wrote.

    Notes
    -----
    - `ISMN_Interface(data_dir, parallel=...)` scans every file and writes
      <data_dir>/python_metadata/<data_dir name>.csv on first use, and reuses
      it afterwards. Do not rebuild it if it already exists (it is slow).
    - Import ismn inside this function so `--help` works without it installed.
    - Check the ismn log for files it skipped and count them. (No header-only
      files were found in the North America subset; the smallest files have a
      header plus one data row.)
    """
    # TODO: from ismn.interface import ISMN_Interface; build it; locate the csv.
    raise NotImplementedError


def load_metadata_csv(csv_path: Path) -> pd.DataFrame:
    """Read the ismn metadata csv, which has a two-row (variable, key) header.

    key is one of: val, depth_from, depth_to.
    """
    # TODO: pd.read_csv(csv_path, index_col=0, header=[0, 1], low_memory=False)
    raise NotImplementedError


def flatten_columns(meta: pd.DataFrame) -> pd.DataFrame:
    """Flatten the two-level columns into single names Spark can read.

    ("climate_KG", "val")          -> "climate_KG"
    ("clay_fraction", "depth_from") -> "clay_fraction_depth_from"
    """
    # TODO: rename columns; check the result has no duplicate names.
    raise NotImplementedError


# ---------------------------------------------------------------------------
# Label
# ---------------------------------------------------------------------------
def in_bbox(lat: pd.Series, lon: pd.Series, bbox: BBox) -> pd.Series:
    """Boolean mask: which (lat, lon) pairs fall inside `bbox` (inclusive)."""
    # TODO
    raise NotImplementedError


def add_region_columns(manifest: pd.DataFrame) -> pd.DataFrame:
    """Add `hemisphere` and `region` columns from latitude / longitude.

    hemisphere : "north" if latitude >= 0 else "south".
    region     : the first box in REGION_ORDER that contains the station,
                 else REGION_OTHER. Most specific wins, so a Colorado station
                 is "colorado", not "conus".

    Notes
    -----
    - Label per station, not per file: all files of a station must get the
      same labels.
    - Rows with a missing latitude or longitude: decide (drop or "other") and
      report how many.
    """
    # TODO: start everything at REGION_OTHER, then assign in REVERSE
    #       REGION_ORDER so the most specific box is written last.
    # NOTE: a box test alone is wrong for regions with outlines
    #       (regions.REGION_SHAPES, e.g. four_corners). Simplest correct way:
    #       take one (latitude, longitude) per station, call
    #       regions.region_of() on each, and map the labels back. There are
    #       only a few thousand stations, so plain Python is fast enough.
    raise NotImplementedError


def add_depth_layer(manifest: pd.DataFrame,
                    layers: tuple[float, ...] = NOMINAL_LAYERS_M,
                    tolerance: float = DEPTH_TOLERANCE_M) -> pd.DataFrame:
    """Add a `depth_layer` column: the nominal layer each soil sensor belongs to.

    - Only rows whose variable is in SOIL_VARIABLES get a layer.
    - A soil sensor with no layer within `tolerance` gets a null layer and is
      reported, not dropped here.
    - Sensors that span a range (depth_from != depth_to): decide which depth
      represents them (midpoint?) and say so in the report.
    """
    # TODO: nearest layer within tolerance.
    raise NotImplementedError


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

    Notes
    -----
    - Compare depth layers with a tolerance, not ==, they are floats.
    - Return a copy; never mutate the full manifest.
    """
    # TODO
    raise NotImplementedError


def summarize_scope(manifest: pd.DataFrame) -> pd.DataFrame:
    """Counts for the report: stations and files per region / network / variable.

    Also worth printing: stations per hemisphere, soil files per depth_layer,
    and how many soil sensors had no layer.
    """
    # TODO: groupby + nunique("station") / size()
    raise NotImplementedError


def station_dirs(manifest: pd.DataFrame) -> list[str]:
    """Distinct "<Network>/<Station>" folders in the manifest, sorted.

    This is the list of folders to upload for a scope. Take it from the first
    two components of `file_path` rather than rebuilding it from the network
    and station columns, so it always matches what is on disk.
    """
    # TODO
    raise NotImplementedError


# ---------------------------------------------------------------------------
# Check and write
# ---------------------------------------------------------------------------
def validate_manifest(manifest: pd.DataFrame, data_dir: Path) -> None:
    """Fail loudly if the manifest cannot serve as a join table.

    Checks
    ------
    - `file_path` is unique and relative ("<Network>/<Station>/<file>.stm").
    - Every file_path exists under data_dir.
    - Required columns are present and non-null: network, station, variable,
      latitude, longitude, region, hemisphere.
    - Every station has exactly one region and one hemisphere.
    """
    # TODO
    raise NotImplementedError


def write_manifest(manifest: pd.DataFrame, out_path: Path) -> None:
    """Write the manifest as a single csv (small: one row per sensor file)."""
    # TODO: manifest.to_csv(out_path, index=False)
    raise NotImplementedError


def write_station_list(dirs: list[str], out_path: Path) -> None:
    """Write one "<Network>/<Station>" folder per line."""
    # TODO
    raise NotImplementedError


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("data_dir", type=Path,
                        help="Extracted archive root (contains network folders).")
    parser.add_argument("manifest_out", type=Path,
                        help="Where to write the manifest csv (outside the repo).")
    parser.add_argument("--parallel", action="store_true",
                        help="Collect metadata in parallel (faster on big trees).")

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

    csv_path = collect_metadata(args.data_dir, parallel=args.parallel)
    manifest = flatten_columns(load_metadata_csv(csv_path))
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
    print(summarize_scope(manifest))

    write_manifest(manifest, args.manifest_out)
    print(f"Wrote {len(manifest)} manifest rows to {args.manifest_out}")

    if args.station_list:
        dirs = station_dirs(manifest)
        write_station_list(dirs, args.station_list)
        print(f"Wrote {len(dirs)} station folders to {args.station_list}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
