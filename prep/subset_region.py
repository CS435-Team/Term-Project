"""Copy one region's stations out of the full ISMN extraction.

Runs locally, standard library only. Selects every station whose header
latitude/longitude falls inside the region and copies its whole folder:
all variables, all depths, the full time range. Further trimming (depth,
years, more networks) happens later, in the manifest and in Spark.

Networks on the exclusion list in prep/networks.py (ICN, IOWA, AWDN,
FLUXNET-AMERIFLUX) are left out unless --keep-excluded is given.

The output keeps ISMN's own layout, so it can be handed to the ismn tool or
uploaded to HDFS as it is:

    OUT_DIR/<Network>/<Station>/*.stm
    OUT_DIR/<Network>/<Station>/*_static_variables.csv
    OUT_DIR/stations.csv            one row per selected station
    OUT_DIR/<ISMN readme / flag description files>

Usage (from the repo root):
    python -m prep.subset_region DATA_DIR OUT_DIR --region colorado [--dry-run] [--keep-excluded]

Example:
    python -m prep.subset_region ../ismn-data/ismn-data-full ../ismn-data/colorado --region colorado

Re-apply the rules to a subset that already exists (no copy; deletes what no
longer belongs, asks first, rewrites stations.csv):
    python -m prep.subset_region ../ismn-data/north_america --in-place --region north_america --dry-run
    python -m prep.subset_region ../ismn-data/north_america --in-place --region north_america

Expected on the 2026-11-30 archive, exclusion list applied:
    colorado       91 stations,  9 networks,  2,123 .stm files,  2.50 GB (none of the four are in Colorado)
    four_corners   402 stations, 10 networks,  7,703 .stm files, 11.49 GB (CO 91, UT 190, AZ 66, NM 55)
    north_america  1,447 stations, 13 networks, 25,686 .stm files, 39.68 GB
With --keep-excluded, north_america is 1,530 stations, 17 networks, 26,346 files, 39.86 GB.
"""
from __future__ import annotations

import argparse
import csv
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path

from prep.networks import EXCLUDED_NETWORKS
from prep.regions import REGIONS, hemisphere_of, in_scope

# Folders inside the data root that are not networks.
SKIP_DIRS = {"python_metadata"}


@dataclass
class Station:
    network: str
    station: str          # folder name, e.g. "BerthoudSummit"
    latitude: float
    longitude: float
    elevation: float
    n_stm: int
    stm_bytes: int

    @property
    def rel_dir(self) -> str:
        return f"{self.network}/{self.station}"


def read_station(station_dir: Path) -> Station | None:
    """Read a station's position from the header line of one of its .stm files.

    Header (9 tokens): CSE NETWORK STATION LAT LON ELEV DEPTH_FROM DEPTH_TO 'SENSOR'
    Returns None if the folder has no .stm files or the header cannot be read.
    """
    stm_files = sorted(station_dir.glob("*.stm"))
    if not stm_files:
        return None
    with stm_files[0].open("rb") as fh:
        header = fh.readline().split()
    try:
        lat, lon, elev = float(header[3]), float(header[4]), float(header[5])
    except (IndexError, ValueError):
        return None
    return Station(
        network=station_dir.parent.name,
        station=station_dir.name,
        latitude=lat,
        longitude=lon,
        elevation=elev,
        n_stm=len(stm_files),
        stm_bytes=sum(f.stat().st_size for f in stm_files),
    )


def scan_stations(data_dir: Path) -> tuple[list[Station], list[Path]]:
    """Read every station under data_dir. Returns (stations, unreadable folders)."""
    stations: list[Station] = []
    unreadable: list[Path] = []
    for network_dir in sorted(p for p in data_dir.iterdir() if p.is_dir()):
        if network_dir.name in SKIP_DIRS:
            continue
        for station_dir in sorted(p for p in network_dir.iterdir() if p.is_dir()):
            station = read_station(station_dir)
            if station is None:
                unreadable.append(station_dir)
            else:
                stations.append(station)
    return stations, unreadable


def select_region(stations: list[Station], region: str) -> list[Station]:
    """Keep the stations inside `region` (nested regions included)."""
    return [s for s in stations if in_scope(s.latitude, s.longitude, region)]


def drop_excluded_networks(stations: list[Station]) -> tuple[list[Station], list[Station]]:
    """Split stations into (kept, dropped) using networks.EXCLUDED_NETWORKS."""
    kept = [s for s in stations if s.network not in EXCLUDED_NETWORKS]
    dropped = [s for s in stations if s.network in EXCLUDED_NETWORKS]
    return kept, dropped


def print_excluded(dropped: list[Station]) -> None:
    """Print what the exclusion list removed from this region, with the reason."""
    if not dropped:
        print("\nExcluded networks: none present in this region.")
        return
    print(f"\nExcluded networks: {len(dropped)} stations, "
          f"{sum(s.n_stm for s in dropped):,} .stm files, "
          f"{sum(s.stm_bytes for s in dropped) / 1e9:.2f} GB left out")
    for network in sorted({s.network for s in dropped}):
        group = [s for s in dropped if s.network == network]
        print(f"  {network} ({len(group)} stations): {EXCLUDED_NETWORKS[network]}")


def print_summary(selected: list[Station], region: str) -> None:
    """Print totals and a per-network breakdown (numbers for the report)."""
    by_network: dict[str, list[Station]] = {}
    for s in selected:
        by_network.setdefault(s.network, []).append(s)

    total_files = sum(s.n_stm for s in selected)
    total_bytes = sum(s.stm_bytes for s in selected)
    print(f"\n{region}: {len(selected)} stations, {len(by_network)} networks, "
          f"{total_files:,} .stm files, {total_bytes / 1e9:.2f} GB")
    print(f"  {'network':<20}{'stations':>9}{'files':>8}{'GB':>8}")
    for network, group in sorted(by_network.items(), key=lambda kv: -len(kv[1])):
        print(f"  {network:<20}{len(group):>9}{sum(s.n_stm for s in group):>8}"
              f"{sum(s.stm_bytes for s in group) / 1e9:>8.2f}")


def write_station_table(selected: list[Station], out_path: Path) -> None:
    """Write stations.csv: one row per selected station."""
    with out_path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["network", "station", "station_dir", "latitude", "longitude",
                         "elevation", "hemisphere", "n_stm_files", "stm_bytes"])
        for s in selected:
            writer.writerow([s.network, s.station, s.rel_dir, s.latitude, s.longitude,
                             s.elevation, hemisphere_of(s.latitude), s.n_stm, s.stm_bytes])


def copy_stations(selected: list[Station], data_dir: Path, out_dir: Path) -> int:
    """Copy each selected station folder to out_dir, keeping <Network>/<Station>/.

    Re-running overwrites files already copied. Returns the number of files copied.
    """
    n_files = 0
    for i, s in enumerate(selected, start=1):
        src = data_dir / s.rel_dir
        dst = out_dir / s.rel_dir
        shutil.copytree(src, dst, dirs_exist_ok=True)
        n_files += sum(1 for p in dst.iterdir() if p.is_file())
        print(f"\r  copied {i}/{len(selected)} stations", end="", flush=True)
    print()
    return n_files


def prune_in_place(data_dir: Path, all_stations: list[Station], keep: list[Station],
                   dry_run: bool, assume_yes: bool) -> int:
    """Trim an existing subset folder to the current rules, without copying.

    Deletes every station folder under data_dir that is not in `keep` (outside
    the region, or in an excluded network), removes network folders left
    empty, and rewrites stations.csv. Station folders with no readable .stm
    are left alone.

    This DELETES files. It prints what will go and asks for confirmation
    unless assume_yes is set; with dry_run it only prints.
    """
    keep_dirs = {s.rel_dir for s in keep}
    remove = [s for s in all_stations if s.rel_dir not in keep_dirs]

    if not remove:
        print("\nIn place: nothing to remove, the folder already matches.")
    else:
        print(f"\nIn place: {len(remove)} station folders to remove, "
              f"{sum(s.n_stm for s in remove):,} .stm files, "
              f"{sum(s.stm_bytes for s in remove) / 1e9:.2f} GB")
        for network in sorted({s.network for s in remove}):
            group = [s for s in remove if s.network == network]
            print(f"  {network:<20}{len(group):>5} stations")

    if dry_run:
        print("\nDry run: nothing removed, stations.csv not rewritten.")
        return 0

    if remove and not assume_yes:
        answer = input(f"\nPermanently delete {len(remove)} station folders under "
                       f"{data_dir}? Type 'yes' to continue: ")
        if answer.strip().lower() != "yes":
            print("Aborted: nothing removed.")
            return 1

    for s in remove:
        shutil.rmtree(data_dir / s.rel_dir)
    for network in sorted({s.network for s in remove}):
        network_dir = data_dir / network
        if network_dir.is_dir() and not any(network_dir.iterdir()):
            network_dir.rmdir()

    write_station_table(keep, data_dir / "stations.csv")
    print(f"Done: {len(remove)} station folders removed, {len(keep)} kept, "
          f"stations.csv rewritten.")
    return 0


def copy_top_level_files(data_dir: Path, out_dir: Path) -> None:
    """Copy the archive's readme, flag descriptions and citation files."""
    for path in data_dir.iterdir():
        if path.is_file() and path.suffix != ".zip":
            shutil.copy2(path, out_dir / path.name)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("data_dir", type=Path,
                        help="Full extraction root (contains the network folders).")
    parser.add_argument("out_dir", type=Path, nargs="?", default=None,
                        help="Where to write the subset (outside the repo). "
                             "Leave out with --in-place.")
    parser.add_argument("--in-place", action="store_true",
                        help="Trim DATA_DIR itself to the region and exclusion "
                             "list instead of copying: DELETES the station "
                             "folders that do not belong and rewrites stations.csv.")
    parser.add_argument("--yes", action="store_true",
                        help="With --in-place: do not ask before deleting.")
    parser.add_argument("--region", choices=sorted(REGIONS), default="colorado",
                        help="Region to select (default: %(default)s).")
    parser.add_argument("--dry-run", action="store_true",
                        help="Only scan and print the summary; copy nothing.")
    parser.add_argument("--keep-excluded", action="store_true",
                        help="Also copy the networks on the exclusion list "
                             "(prep/networks.py). Default: leave them out.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    data_dir: Path = args.data_dir.resolve()

    if not data_dir.is_dir():
        print(f"error: data root not found: {data_dir}", file=sys.stderr)
        return 1
    if args.in_place and args.out_dir is not None:
        print("error: --in-place works on DATA_DIR itself; do not give OUT_DIR", file=sys.stderr)
        return 1
    if not args.in_place:
        if args.out_dir is None:
            print("error: OUT_DIR is required (or use --in-place)", file=sys.stderr)
            return 1
        out_dir: Path = args.out_dir.resolve()
        if out_dir == data_dir or data_dir in out_dir.parents:
            print("error: out_dir must not be the data root or inside it", file=sys.stderr)
            return 1

    print(f"Scanning stations under {data_dir} ...")
    stations, unreadable = scan_stations(data_dir)
    print(f"  {len(stations)} stations read, {len(unreadable)} folders without a readable .stm")

    selected = select_region(stations, args.region)
    if not args.keep_excluded:
        selected, dropped = drop_excluded_networks(selected)
        print_excluded(dropped)
    print_summary(selected, args.region)

    if not selected:
        print("error: no stations selected", file=sys.stderr)
        return 1
    if args.in_place:
        return prune_in_place(data_dir, stations, selected,
                              dry_run=args.dry_run, assume_yes=args.yes)
    if args.dry_run:
        print("\nDry run: nothing copied.")
        return 0

    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"\nCopying to {out_dir} ...")
    n_files = copy_stations(selected, data_dir, out_dir)
    copy_top_level_files(data_dir, out_dir)
    write_station_table(selected, out_dir / "stations.csv")
    print(f"Done: {n_files:,} files in {len(selected)} station folders, "
          f"station table at {out_dir / 'stations.csv'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
