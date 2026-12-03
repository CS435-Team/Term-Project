"""Job B (stage 4): hourly readings -> one row per station and day.

Runs on the Spark cluster, or in local mode (Colorado first).

Input
-----
HOURLY_DIR : Parquet from parse_hourly.py, partitioned by variable/year.

Output (wide, one row per network, station, date)
-------------------------------------------------
network, station, date, year,
sm_mean, sm_min, sm_max, sm_n          soil moisture at the target layer
ts_mean, ts_min, ts_max                soil temperature at the target layer
ta_mean, ta_min, ta_max                air temperature
p_sum                                  precipitation (a daily TOTAL, not a mean)
sd_mean, sweq_mean                     snow depth, snow water equivalent
partitioned by year.

Steps and the numbers behind them
---------------------------------
1. Keep readings whose flags are exactly ["G"]           (keep_good)
2. Drop physically impossible values                     (drop_impossible)
3. Per sensor and day: mean, min, max, n = readings      (daily_stats)
4. Coverage: n / expected >= MIN_DAILY_COVERAGE          (apply_coverage)
       expected = 24 for an hourly sensor, 1 for a daily one (PBO_H2O)
5. One value per station, variable and day               (one_sensor_per_station)
6. Variables become columns                              (pivot_wide)

Shuffle cost: step 3 is the one large shuffle. Spark pre-aggregates inside
each partition first, so an hourly sensor sends about 1 row per day instead
of 24: roughly rows / 24 cross the network. Step 6 shuffles the daily rows
again, which is small by then.

Checks to print on every run
----------------------------
    hourly rows in = good rows + rows dropped by flag
    sensor-days    = days kept + days dropped by coverage
and the share of sensor-days lost at each step, per variable.

Usage:
    spark-submit jobs/daily_aggregate.py HOURLY_DIR OUT_DIR
        [--depth-layer 0.05] [--min-coverage 0.8] [--years FIRST LAST]
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: F401  (used once the TODOs are filled in)

GOOD_FLAG = "G"
MIN_DAILY_COVERAGE = 0.8        # proposal: more than 80% of a day's readings
TARGET_DEPTH_LAYER_M = 0.05     # soil variables are taken at this nominal layer
SOIL_VARIABLES = ("sm", "ts", "su")

# variable -> (lowest, highest) believable value. Outside this is dropped.
# TODO: confirm units and limits against the ISMN documentation.
VALID_RANGE = {
    "sm": (0.0, 1.0),        # m^3/m^3
    "ts": (-60.0, 60.0),     # degrees C
    "ta": (-60.0, 60.0),     # degrees C
    "p": (0.0, 500.0),       # mm per reading
    "sd": (0.0, 20000.0),    # mm
    "sweq": (0.0, 10000.0),  # mm
}

# variable -> how a day's readings are combined. Precipitation is summed.
DAILY_STATS = {
    "sm": ("mean", "min", "max", "n"),
    "ts": ("mean", "min", "max"),
    "ta": ("mean", "min", "max"),
    "p": ("sum",),
    "sd": ("mean",),
    "sweq": ("mean",),
}


def build_spark(app_name: str = "ismn-daily-aggregate") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    # TODO
    raise NotImplementedError


def load_hourly(spark: SparkSession, hourly_dir: str,
                years: tuple[int, int] | None, depth_layer: float) -> DataFrame:
    """Read the hourly table, keeping only what this job needs.

    - Filter on `variable` and `year` so whole folders are skipped.
    - Soil variables: keep rows at `depth_layer` only. Other variables have
      no soil depth and are always kept.
    """
    # TODO
    raise NotImplementedError


def keep_good(hourly: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split into (good, flagged). Good means ismn_flags == [GOOD_FLAG].

    Notes
    -----
    - The proposal allows revisiting this if too few rows are "G". The local
      audit (audit_flags.csv) shows which other codes are common.
    - Frozen-soil readings are usually flagged already (D-codes); the
      explicit soil temperature < 0 filter happens in build_features.py.
    """
    # TODO
    raise NotImplementedError


def drop_impossible(good: DataFrame) -> DataFrame:
    """Drop values outside VALID_RANGE for their variable."""
    # TODO: build one condition from VALID_RANGE; do not use a Python UDF.
    raise NotImplementedError


def daily_stats(good: DataFrame) -> DataFrame:
    """Aggregate to one row per sensor and day.

    Group by: network, station, variable, depth_from, depth_to, instrument,
              date (= to_date(ts), UTC).
    Returns : those keys plus mean, min, max, total, n.

    Notes
    -----
    - `date` is the UTC day. A local-time day would differ by 5 to 9 hours in
      North America; say which one is used in the report.
    - This is the job's one large shuffle (see the module docstring).
    """
    # TODO
    raise NotImplementedError


def apply_coverage(daily: DataFrame, min_coverage: float) -> tuple[DataFrame, DataFrame]:
    """Split sensor-days into (kept, dropped) by coverage = n / expected.

    `expected` is the sensor's usual number of readings per day.

    Notes
    -----
    - Do not hard-code 24: PBO_H2O reports once a day, some sensors every
      30 minutes. One option: expected = the most common n for that sensor
      (a small second aggregation, joined back by broadcast).
    - Counting only "G" readings means a day with 24 readings but 10 flagged
      has coverage 14/24 = 0.58 and is dropped. That is the intended meaning.
    """
    # TODO
    raise NotImplementedError


def one_sensor_per_station(daily: DataFrame) -> DataFrame:
    """Reduce to one value per station, variable and day.

    Some stations have two or more sensors for the same variable and layer
    (replacements, redundant probes).
    """
    # TODO: decide the rule: average the sensors, or take the one with the
    #       most readings that day. Record the choice in NOTES.md.
    raise NotImplementedError


def pivot_wide(daily: DataFrame) -> DataFrame:
    """Turn variables into columns: one row per network, station, date.

    Notes
    -----
    - Pass the list of variables to pivot() explicitly. Without it Spark runs
      an extra job just to find the distinct values.
    - Missing variables become nulls (SNOTEL has no precipitation). Keep the
      nulls here; build_features.py decides what to do with them.
    """
    # TODO: column names follow DAILY_STATS, e.g. sm_mean, p_sum.
    raise NotImplementedError


def write_daily(wide: DataFrame, out_dir: str) -> None:
    """Write partitioned by year. The table is small: a few files per year."""
    # TODO
    raise NotImplementedError


def report_counts(hourly: DataFrame, good: DataFrame, daily: DataFrame,
                  kept: DataFrame, wide: DataFrame) -> dict[str, int]:
    """Print and return the row counts from the module docstring, per variable."""
    # TODO
    raise NotImplementedError


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("hourly_dir", help="Hourly Parquet from parse_hourly.py.")
    parser.add_argument("out_dir", help="Daily Parquet output directory.")
    parser.add_argument("--depth-layer", type=float, default=TARGET_DEPTH_LAYER_M,
                        help="Nominal soil layer in metres for soil variables.")
    parser.add_argument("--min-coverage", type=float, default=MIN_DAILY_COVERAGE,
                        help="Smallest share of a day's readings to keep the day.")
    parser.add_argument("--years", type=int, nargs=2, metavar=("FIRST", "LAST"),
                        default=None, help="Only these years, inclusive.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_spark()

    hourly = load_hourly(spark, args.hourly_dir,
                         tuple(args.years) if args.years else None, args.depth_layer)
    good, _flagged = keep_good(hourly)
    daily = daily_stats(drop_impossible(good))
    kept, _dropped = apply_coverage(daily, args.min_coverage)
    wide = pivot_wide(one_sensor_per_station(kept))

    write_daily(wide, args.out_dir)
    report_counts(hourly, good, daily, kept, wide)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
