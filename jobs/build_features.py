"""Job C (stage 5): daily table -> model-ready features with a station split.

Runs on the Spark cluster, or in local mode (Colorado first).

Input
-----
DAILY_DIR : Parquet from daily_aggregate.py (one row per station and day).
STATIONS  : station table csv with the static columns: network, station,
            latitude, longitude, elevation, climate class, land cover, soil
            texture. Either a station-level cut of the manifest or the local
            audit's audit_stations.csv.

Output (one row per station and day that has a target and its lags)
-------------------------------------------------------------------
keys     : network, station, date, split
target   : sm_mean                         (TARGET)
lags     : <column>_lag1, _lag3, _lag7     for every column in LAG_COLUMNS
calendar : month, doy_sin, doy_cos
static   : latitude, longitude, elevation, climate_kg, landcover,
           clay_fraction, sand_fraction, silt_fraction
partitioned by split (train | val | test).

The split
---------
    bucket = hash(network, station) mod 10
    0-6 -> train, 7-8 -> val, 9 -> test
Whole stations go to one side. A random row split would leak: day t and day
t+1 of the same station are nearly identical, and the lag features copy
yesterday's target into today's row.

Lags and missing days
---------------------
A lag of k days must mean "the value k calendar days earlier", not "k rows
earlier". After the coverage filter a station has missing days, so a
row-offset lag() would silently reach further back. See add_lags().

Shuffle cost: one shuffle that groups rows by station (a few million rows),
plus a broadcast join with the station table (about a thousand rows).

Usage:
    spark-submit jobs/build_features.py DAILY_DIR STATIONS OUT_DIR
        [--keep-frozen]
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: F401  (used once the TODOs are filled in)
from pyspark.sql import Window  # noqa: F401

TARGET = "sm_mean"
LAGS = (1, 3, 7)                                   # days, from the proposal
LAG_COLUMNS = ("sm_mean", "ts_mean", "ta_mean", "p_sum", "sd_mean", "sweq_mean")
FROZEN_BELOW_C = 0.0                               # proposal: drop soil temp < 0 C

# bucket = hash mod SPLIT_BUCKETS; the first number each split does NOT include.
SPLIT_BUCKETS = 10
TRAIN_BELOW = 7        # buckets 0-6
VAL_BELOW = 9          # buckets 7-8; bucket 9 is test

STATIC_COLUMNS = ("latitude", "longitude", "elevation", "climate_kg", "landcover",
                  "clay_fraction", "sand_fraction", "silt_fraction")


def build_spark(app_name: str = "ismn-build-features") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    # TODO
    raise NotImplementedError


def load_daily(spark: SparkSession, daily_dir: str) -> DataFrame:
    """Read the daily table."""
    # TODO
    raise NotImplementedError


def load_stations(spark: SparkSession, stations_path: str) -> DataFrame:
    """Read the station table and keep the keys plus STATIC_COLUMNS.

    Give the csv an explicit schema. It is small and will be broadcast.
    """
    # TODO: rename source columns to the STATIC_COLUMNS names here.
    raise NotImplementedError


def drop_frozen(daily: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split into (thawed, frozen): frozen means ts_mean < FROZEN_BELOW_C.

    Notes
    -----
    - Decide what to do when ts_mean is null (no soil temperature sensor):
      keep the row, or drop it. Keeping is the default assumption here.
    - Do this BEFORE the lags, or decide deliberately: a lag that points at a
      frozen day will then be null.
    """
    # TODO
    raise NotImplementedError


def add_calendar(daily: DataFrame) -> DataFrame:
    """Add month, and day-of-year as a point on a circle.

        doy_sin = sin(2 pi doy / 365.25),  doy_cos = cos(2 pi doy / 365.25)

    The pair makes 31 December and 1 January neighbours; a plain day number
    puts them 364 apart.
    """
    # TODO
    raise NotImplementedError


def add_lags(daily: DataFrame) -> DataFrame:
    """Add <column>_lag<k> for every column in LAG_COLUMNS and k in LAGS.

    Notes
    -----
    - Use calendar days. One way: day_number = datediff(date, some fixed
      date), then a window partitioned by (network, station), ordered by
      day_number, with rangeBetween(-k, -k). A missing day then gives null.
    - The other way: self-join on (network, station, date + k). Same answer,
      one join per lag instead of one window.
    - Worked example, k = 1, station has days 1, 2, 4 (day 3 was dropped):
          day 2 -> lag1 = day 1's value
          day 4 -> lag1 = null   (row-offset lag() would wrongly give day 2)
    """
    # TODO
    raise NotImplementedError


def add_static(features: DataFrame, stations: DataFrame) -> DataFrame:
    """Broadcast-join the station table on (network, station).

    Count stations that find no match: they should be zero.
    """
    # TODO
    raise NotImplementedError


def assign_split(features: DataFrame) -> DataFrame:
    """Add `split` from a hash of (network, station). See the module docstring.

    Notes
    -----
    - Deterministic: the same station always lands in the same split, on any
      machine and in any run. No shuffle is needed.
    - With few stations the shares wobble: Colorado's 91 stations will not be
      exactly 70/20/10. Print the station count per split.
    - Rare climate classes may be missing from val or test. For the
      classification stretch goal, stratify by class or group to main letters.
    """
    # TODO: F.pmod(F.xxhash64("network", "station"), SPLIT_BUCKETS)
    raise NotImplementedError


def drop_incomplete(features: DataFrame, required: tuple[str, ...]) -> tuple[DataFrame, DataFrame]:
    """Split into (complete, incomplete): incomplete has a null in `required`.

    `required` is at least TARGET and its lags. Leave precipitation and snow
    out of it at first: most stations lack one of them, and requiring all
    would drop most of the table.
    """
    # TODO
    raise NotImplementedError


def write_features(features: DataFrame, out_dir: str) -> None:
    """Write partitioned by split."""
    # TODO
    raise NotImplementedError


def report_counts(daily: DataFrame, thawed: DataFrame, complete: DataFrame) -> dict[str, int]:
    """Print rows and stations at each step, and rows and stations per split."""
    # TODO
    raise NotImplementedError


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("daily_dir", help="Daily Parquet from daily_aggregate.py.")
    parser.add_argument("stations", help="Station table csv with static columns.")
    parser.add_argument("out_dir", help="Features Parquet output directory.")
    parser.add_argument("--keep-frozen", action="store_true",
                        help="Do not drop days with soil temperature below 0 C.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_spark()

    daily = load_daily(spark, args.daily_dir)
    thawed = daily if args.keep_frozen else drop_frozen(daily)[0]
    features = add_lags(add_calendar(thawed))
    features = add_static(features, load_stations(spark, args.stations))
    features = assign_split(features)
    required = (TARGET,) + tuple(f"{TARGET}_lag{k}" for k in LAGS)
    complete, _incomplete = drop_incomplete(features, required)

    write_features(complete, args.out_dir)
    report_counts(daily, thawed, complete)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
