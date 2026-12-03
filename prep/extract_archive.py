"""Stage 0: extract selected networks from the full ISMN archive zip.

Runs locally. The archive and the extracted tree live OUTSIDE this repo
(e.g. ../ismn-data/), never inside it.

Archive layout (top-level folder per network):
    <Network>/<Station>/<Network>_<Network>_<Station>_<var>_<depth_from>_<depth_to>_<sensor>_<start>_<end>.stm
    <Network>/<Station>/<Network>_<Network>_<Station>_static_variables.csv

Usage:
    python -m prep.extract_archive ARCHIVE OUT_DIR [--networks SNOTEL USCRN]
"""
from __future__ import annotations

import argparse
import zipfile
from pathlib import Path

DEFAULT_NETWORKS = ("SNOTEL", "USCRN")


def select_members(names: list[str], networks: tuple[str, ...]) -> list[str]:
    """Return the archive member names that belong to the requested networks.

    Parameters
    ----------
    names : every member name in the zip (zf.namelist()).
    networks : top-level network folder names, e.g. ("SNOTEL", "USCRN").

    Notes
    -----
    - Match on the "<Network>/" prefix, not a substring, so "SNOTEL" does not
      also pick up some other network whose name merely contains it.
    - Keep both .stm files and *_static_variables.csv (stage 1 needs the csv).
    """
    # TODO: filter `names` by "<network>/" prefix.
    raise NotImplementedError


def extract_networks(archive: Path, out_dir: Path,
                     networks: tuple[str, ...] = DEFAULT_NETWORKS) -> int:
    """Extract the requested networks from `archive` into `out_dir`.

    Returns the number of files extracted.

    Notes
    -----
    - Report requested networks that are missing from the archive instead of
      silently extracting nothing.
    - Safe to re-run: decide whether existing files are overwritten or skipped.
    """
    # TODO: open the zip, call select_members(), extractall(out_dir, members).
    # TODO: warn for each network with zero matching members.
    raise NotImplementedError


def summarize(out_dir: Path) -> dict[str, int]:
    """Count what landed on disk: stations, .stm files and bytes per network.

    These are numbers for the report (dataset size), so keep them.
    """
    # TODO: walk out_dir/<Network>/<Station>/ and count.
    raise NotImplementedError


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("archive", type=Path,
                        help="Path to the downloaded ISMN archive zip.")
    parser.add_argument("out_dir", type=Path,
                        help="Directory to extract into (outside the repo).")
    parser.add_argument("--networks", nargs="+", default=list(DEFAULT_NETWORKS),
                        help="Network folders to extract (default: %(default)s).")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    n_files = extract_networks(args.archive, args.out_dir, tuple(args.networks))
    print(f"Extracted {n_files} files to {args.out_dir}")
    print(summarize(args.out_dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
