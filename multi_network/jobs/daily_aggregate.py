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
1. Mark each reading usable or not                       (mark_usable)
       usable = flags are exactly ["G"]  AND  value inside VALID_RANGE
2. Per series and day, in ONE aggregation                (daily_stats)
       series = station + variable + depth, NOT one instrument: see below
       slots  = distinct time slots with any reading
       n      = distinct time slots with a usable reading
       mean, min, max, total over the usable readings
3. expected = the series' most common `slots` per day    (expected_per_day)
       24 for an hourly series, 1 for a daily one (PBO_H2O), 48 for 30 min
4. Coverage: n / expected >= MIN_DAILY_COVERAGE          (apply_coverage)
5. One value per station, variable and day               (one_sensor_per_station)
6. Variables become columns                              (pivot_wide)

Worked example, one hourly series, one day: 24 readings, 10 flagged D03.
    slots = 24, n = 14, expected = 24, coverage = 14/24 = 0.58 < 0.8: dropped.

Shuffle cost: step 2 is the one large shuffle. Spark pre-aggregates inside
each partition first, so an hourly series sends about 1 row per day and
partition instead of 24: roughly rows / 24 cross the network. That is why
the distinct slots are collected as a small set (at most 24-48 timestamps
per day) and not with countDistinct, which would shuffle every row. The
series-day table is then cached; steps 3 to 6 and all the counts run on it.

Why a series is not one instrument
----------------------------------
SNOTEL replaces sensors: a station's 5 cm soil moisture is often two or more
files, one per instrument, that follow each other in time (Four Corners,
5 cm: 205 of 217 SNOTEL stations, none overlapping). If coverage were counted
per instrument, the swap day would be split, e.g. 10 h on the old sensor and
14 h on the new one: 10/24 and 14/24 both fail the 0.8 rule and a complete
day is lost. Counted per depth it is 24/24.

Checks to print on every run
----------------------------
    hourly rows in = good rows + rows dropped by flag
    series-days    = days kept + days dropped by coverage
and the share of series-days lost at each step, per variable.

Usage:
    spark-submit jobs/daily_aggregate.py HOURLY_DIR OUT_DIR
        [--depth-layer 0.05] [--min-coverage 0.8]
        [--start-date YYYY-MM-DD] [--end-date YYYY-MM-DD] | [--years FIRST LAST]
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark import StorageLevel
from pyspark.sql import Column, Window
from pyspark.sql import functions as F

GOOD_FLAG = "G"
MIN_DAILY_COVERAGE = 0.8        # design.md: skip days missing more than 20% of readings
TARGET_DEPTH_LAYER_M = 0.05     # soil variables are taken at this nominal layer
SOIL_VARIABLES = ("sm", "ts", "su")
SERIES = ["network", "station", "variable", "depth_from", "depth_to"]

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
# name used in the wide table -> column of the series-day table
STAT_COLUMN = {"mean": "mean", "min": "min", "max": "max", "sum": "total", "n": "n"}


def build_spark(app_name: str = "ismn-daily-aggregate") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def load_hourly(spark: SparkSession, hourly_dir: str, start: date | None,
                end: date | None, depth_layer: float) -> DataFrame:
    """Read the hourly table, keeping only what this job needs.

    - start and end are UTC days, both inclusive, None = no limit; the same
      rule as apply_window() in parse_hourly.py.
    - Filter on `variable` and on `year` between start.year and end.year so
      whole folders are skipped, THEN on ts for the exact days. The year
      filter alone would let all of 2016 through for a 2016-12-01 start.
    - Soil variables: keep rows at `depth_layer` only. Other variables have
      no soil depth and are always kept.
    """
    hourly = spark.read.parquet(hourly_dir).filter(F.col("variable").isin(*DAILY_STATS))
    if start is not None:
        hourly = hourly.filter(
            (F.col("year") >= start.year)
            & (F.col("ts") >= F.lit(f"{start} 00:00:00").cast("timestamp")))
    if end is not None:
        hourly = hourly.filter(
            (F.col("year") <= end.year)
            & (F.col("ts") < F.lit(f"{end + timedelta(days=1)} 00:00:00").cast("timestamp")))
    is_soil = F.col("variable").isin(*SOIL_VARIABLES)
    at_layer = F.abs(F.col("depth_layer") - F.lit(depth_layer)) < 1e-6
    # A soil row with no layer makes `at_layer` null, and filter() drops null.
    return hourly.filter(~is_soil | at_layer)


def good_condition() -> Column:
    """True when the ISMN flags are exactly [GOOD_FLAG].

    Notes
    -----
    - The proposal allows revisiting this if too few rows are "G". The local
      audit (audit_flags.csv) shows which other codes are common.
    - Frozen-soil readings are usually flagged already (D-codes); the
      explicit soil temperature < 0 filter happens in build_features.py.
    """
    return F.coalesce(F.col("ismn_flags") == F.array(F.lit(GOOD_FLAG)), F.lit(False))


def in_range_condition() -> Column:
    """True when the value is inside VALID_RANGE for its variable. No UDF.

    NaN sorts above every number in Spark, so a NaN fails `value <= highest`.
    """
    condition = F.lit(False)
    for variable, (lowest, highest) in VALID_RANGE.items():
        condition = condition | ((F.col("variable") == variable)
                                 & F.col("value").between(lowest, highest))
    return F.coalesce(condition, F.lit(False))


def mark_usable(hourly: DataFrame) -> DataFrame:
    """Add booleans `good` (flag) and `ok` (flag and believable value).

    Rows are marked, not removed, so one aggregation can count both every
    time slot of a day and the usable ones.
    """
    return (hourly.withColumn("good", good_condition())
                  .withColumn("ok", F.col("good") & in_range_condition()))


def daily_stats(marked: DataFrame) -> DataFrame:
    """Aggregate to one row per series and day.

    Group by: network, station, variable, depth_from, depth_to,
              date (= to_date(ts), UTC).      (no `instrument`: see the module docstring)
    Returns : those keys plus
              rows, rows_good, rows_ok   reading counts (for the report)
              slots                      distinct time slots, any flag
              n                          distinct time slots with a usable reading
              mean, min, max, total      over the usable readings

    Notes
    -----
    - `date` is the UTC day. A local-time day would differ by 5 to 9 hours in
      North America; say which one is used in the report.
    - n counts DISTINCT time slots, not rows. If two instruments ever report
      the same hour, a row count would give 48 for one day and coverage 2.0.
      rows_ok > n marks exactly those days; the report prints how many.
    - This is the job's one large shuffle (see the module docstring).
    """
    usable_value = F.when(F.col("ok"), F.col("value"))

    def count_if(column: str) -> Column:
        return F.sum(F.when(F.col(column), 1).otherwise(0))

    return (marked.groupBy(*SERIES, F.to_date("ts").alias("date"))
            .agg(F.count("*").alias("rows"),
                 count_if("good").alias("rows_good"),
                 count_if("ok").alias("rows_ok"),
                 F.size(F.collect_set("ts")).alias("slots"),
                 F.size(F.collect_set(F.when(F.col("ok"), F.col("ts")))).alias("n"),
                 F.avg(usable_value).alias("mean"),
                 F.min(usable_value).alias("min"),
                 F.max(usable_value).alias("max"),
                 F.sum(usable_value).alias("total")))


def expected_per_day(daily: DataFrame) -> DataFrame:
    """One row per series: `expected` = its most common number of slots per day.

    Taken from ALL readings (`slots`), not the usable ones, so a series that
    is flagged most of the winter still has expected = 24. Ties go to the
    larger number. Small: one row per series.
    """
    frequency = daily.groupBy(*SERIES, "slots").count()
    by_frequency = Window.partitionBy(*SERIES).orderBy(F.desc("count"), F.desc("slots"))
    return (frequency.withColumn("rank", F.row_number().over(by_frequency))
            .filter(F.col("rank") == 1)
            .select(*SERIES, F.col("slots").alias("expected")))


def apply_coverage(daily: DataFrame, expected: DataFrame,
                   min_coverage: float) -> tuple[DataFrame, DataFrame]:
    """Split series-days into (kept, dropped) by coverage = n / expected.

    Notes
    -----
    - 24 is not hard-coded: PBO_H2O reports once a day, some sensors every
      30 minutes. `expected` comes from expected_per_day().
    - Counting only usable readings means a day with 24 readings but 10
      flagged has coverage 14/24 = 0.58 and is dropped. That is the intended
      meaning.
    - min_coverage = 0.8 and expected = 24 need n >= 19.2, so 20 hours.
    """
    with_coverage = (daily.join(F.broadcast(expected), SERIES)
                     .withColumn("coverage", F.col("n") / F.col("expected")))
    enough = F.col("coverage") >= min_coverage
    return with_coverage.filter(enough), with_coverage.filter(~enough)


def one_sensor_per_station(daily: DataFrame) -> DataFrame:
    """Reduce to one value per station, variable and day.

    Instruments at the same depth are already merged in daily_stats(). What
    is left here: two different depths that fall in the same nominal layer
    (e.g. 0.05 m and 0.0-0.05 m), or two air temperature heights. Rule: keep
    the series with the most usable slots that day; ties go to the shallower
    one. Adds `series_that_day` so the report can count the days it touched.
    """
    station_day = Window.partitionBy("network", "station", "variable", "date")
    best_first = station_day.orderBy(F.desc("n"), F.asc("depth_from"), F.asc("depth_to"))
    return (daily.withColumn("series_that_day", F.count("*").over(station_day))
            .withColumn("rank", F.row_number().over(best_first))
            .filter(F.col("rank") == 1).drop("rank"))


def pivot_wide(daily: DataFrame) -> DataFrame:
    """Turn variables into columns: one row per network, station, date.

    Notes
    -----
    - Written as one conditional aggregation over the fixed DAILY_STATS list
      (the same plan pivot() makes when it is given the values), so Spark
      does not run an extra job to find the distinct variables.
    - Missing variables become nulls (SNOTEL has no precipitation). Keep the
      nulls here; build_features.py decides what to do with them.
    """
    columns = [F.max(F.when(F.col("variable") == variable, F.col(STAT_COLUMN[stat])))
               .alias(f"{variable}_{stat}")
               for variable, stats in DAILY_STATS.items() for stat in stats]
    return (daily.groupBy("network", "station", "date").agg(*columns)
            .withColumn("year", F.year("date")))


def write_daily(wide: DataFrame, out_dir: str) -> None:
    """Write partitioned by year. The table is small: a few files per year."""
    (wide.repartition("year").write.partitionBy("year")
         .mode("overwrite").parquet(out_dir))


def report_counts(daily: DataFrame, kept: DataFrame, one: DataFrame,
                  spark: SparkSession, out_dir: str) -> dict[str, dict[str, int]]:
    """Print and return the row counts from the module docstring, per variable."""
    def per_variable(frame: DataFrame, *aggregates: Column) -> dict[str, dict]:
        return {row["variable"]: row.asDict()
                for row in frame.groupBy("variable").agg(*aggregates).collect()}

    before = per_variable(daily, F.sum("rows").alias("rows"), F.sum("rows_good").alias("good"),
                          F.sum("rows_ok").alias("ok"), F.count("*").alias("series_days"),
                          F.sum(F.when(F.col("rows_ok") > F.col("n"), 1).otherwise(0))
                          .alias("overlap_days"))
    after = per_variable(kept, F.count("*").alias("kept"))
    merged = per_variable(one, F.count("*").alias("station_days"),
                          F.sum(F.when(F.col("series_that_day") > 1, 1).otherwise(0))
                          .alias("picked_days"))

    counts: dict[str, dict[str, int]] = {}
    header = (f"{'variable':<9}{'hourly rows':>14}{'flag G':>14}{'in range':>14}"
              f"{'series-days':>13}{'kept':>12}{'lost %':>8}{'station-days':>14}"
              f"{'overlap':>9}{'picked':>8}")
    print(header)
    for variable in DAILY_STATS:
        if variable not in before:
            continue
        b, a, m = before[variable], after.get(variable, {}), merged.get(variable, {})
        row = {"rows": b["rows"], "good": b["good"], "ok": b["ok"],
               "series_days": b["series_days"], "kept": a.get("kept", 0),
               "station_days": m.get("station_days", 0),
               "overlap_days": b["overlap_days"], "picked_days": m.get("picked_days", 0)}
        counts[variable] = row
        lost = 100.0 * (1 - row["kept"] / row["series_days"]) if row["series_days"] else 0.0
        print(f"{variable:<9}{row['rows']:>14,}{row['good']:>14,}{row['ok']:>14,}"
              f"{row['series_days']:>13,}{row['kept']:>12,}{lost:>8.1f}{row['station_days']:>14,}"
              f"{row['overlap_days']:>9,}{row['picked_days']:>8,}")
    print("overlap = series-days where two instruments reported the same slot; "
          "picked = station-days with more than one series in the layer.")
    print(f"wide rows written: {spark.read.parquet(out_dir).count():,}")
    return counts


def resolve_window(parser: argparse.ArgumentParser,
                   args: argparse.Namespace) -> tuple[date | None, date | None]:
    """Turn --years or --start-date/--end-date into (first day, last day), inclusive.

    None on either side means "no limit on that side".
    """
    if args.years and (args.start_date or args.end_date):
        parser.error("use --years or --start-date/--end-date, not both")
    if args.years:
        first, last = args.years
        return date(first, 1, 1), date(last, 12, 31)
    if args.start_date and args.end_date and args.start_date > args.end_date:
        parser.error("--start-date must not be after --end-date")
    return args.start_date, args.end_date


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("hourly_dir", help="Hourly Parquet from parse_hourly.py.")
    parser.add_argument("out_dir", help="Daily Parquet output directory.")
    parser.add_argument("--depth-layer", type=float, default=TARGET_DEPTH_LAYER_M,
                        help="Nominal soil layer in metres for soil variables.")
    parser.add_argument("--min-coverage", type=float, default=MIN_DAILY_COVERAGE,
                        help="Smallest share of a day's readings to keep the day.")
    parser.add_argument("--years", type=int, nargs=2, metavar=("FIRST", "LAST"),
                        default=None,
                        help="Whole calendar years, inclusive. Not with the date options.")
    parser.add_argument("--start-date", type=date.fromisoformat, default=None,
                        help="First UTC day to keep, YYYY-MM-DD (team window: 2016-12-01).")
    parser.add_argument("--end-date", type=date.fromisoformat, default=None,
                        help="Last UTC day to keep, YYYY-MM-DD (team window: 2026-11-30).")
    args = parser.parse_args(argv)
    args.start, args.end = resolve_window(parser, args)
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_spark()

    hourly = load_hourly(spark, args.hourly_dir, args.start, args.end, args.depth_layer)
    daily = daily_stats(mark_usable(hourly)).persist(StorageLevel.MEMORY_AND_DISK)
    kept, _dropped = apply_coverage(daily, expected_per_day(daily), args.min_coverage)
    one = one_sensor_per_station(kept)

    write_daily(pivot_wide(one), args.out_dir)
    report_counts(daily, kept, one, spark, args.out_dir)
    daily.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
