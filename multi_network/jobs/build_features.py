"""Job C (stage 5): daily table -> model-ready features with a station split.

Runs on the Spark cluster, or in local mode (Colorado first).

Input
-----
DAILY_DIR : Parquet from daily_aggregate.py (one row per station and day).
STATIONS  : station table csv with the static columns: network, station,
            latitude, longitude, elevation, climate class, land cover, soil
            texture. Normally stations.csv written next to the manifest by
            prep/build_manifest.py. The local audit's audit_stations.csv also
            works, but it has no soil texture, so those columns come out null.

Output (one row per station and day that has a target and its lags)
-------------------------------------------------------------------
keys     : network, station, date, split
target   : sm_mean                         (TARGET), the value on `date`
lags     : <column>_lag<k>                 for every column in LAG_COLUMNS
           and every k in lags_for(horizon)
calendar : month, doy_sin, doy_cos         (of `date`, the day being predicted)
static   : latitude, longitude, elevation, climate_kg, landcover,
           clay_fraction, sand_fraction, silt_fraction
partitioned by split (train | val | test).

Horizon
-------
A row is the day being predicted, t. With --horizon h the forecast is made
h days earlier, so the newest value a feature may use is day t - h:

    lags_for(h) = (h, h + 2, h + 6)       the proposal's 1, 3, 7 pattern, shifted

    h = 1 -> lags 1, 3, 7      "tomorrow", the main question
    h = 3 -> lags 3, 5, 9
    h = 7 -> lags 7, 9, 13

The column names carry the true lag (sm_mean_lag3 is always three days
back), and the persistence baseline for horizon h is sm_mean_lag<h>. Each
horizon is its own features table: write them to different folders.
Calendar and static columns describe day t or the station, both known in
advance, so they are the same for every horizon.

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
        [--horizon {1,3,7}] [--keep-frozen]
"""
from __future__ import annotations

import argparse
import math

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

TARGET = "sm_mean"
LAGS = (1, 3, 7)                                   # days, from the proposal (horizon 1)
HORIZONS = (1, 3, 7)                               # days ahead, from doc/design.md
LAG_COLUMNS = ("sm_mean", "ts_mean", "ta_mean", "p_sum", "sd_mean", "sweq_mean")
FROZEN_BELOW_C = 0.0                               # proposal: drop soil temp < 0 C

# bucket = hash mod SPLIT_BUCKETS; the first number each split does NOT include.
SPLIT_BUCKETS = 10
TRAIN_BELOW = 7        # buckets 0-6
VAL_BELOW = 9          # buckets 7-8; bucket 9 is test

STATIC_COLUMNS = ("latitude", "longitude", "elevation", "climate_kg", "landcover",
                  "clay_fraction", "sand_fraction", "silt_fraction")
STATIC_TEXT = ("climate_kg", "landcover")          # the rest are numbers
# Other names the same column goes by (the local audit's audit_stations.csv).
STATIC_ALIASES = {"climate_kg": ("climate_kg_2017", "climate_kg_2007"),
                  "landcover": ("landcover_2010",)}


def lags_for(horizon: int) -> tuple[int, ...]:
    """The lags a forecast made `horizon` days ahead may use: LAGS shifted."""
    return tuple(horizon + k - 1 for k in LAGS)


def build_spark(app_name: str = "ismn-build-features") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def load_daily(spark: SparkSession, daily_dir: str) -> DataFrame:
    """Read the daily table."""
    return spark.read.parquet(daily_dir)


def _to_double(column):
    """String column -> double, null when it is not a number (never raises)."""
    looks_numeric = column.rlike(r"^-?\d+(\.\d+)?([eE][-+]?\d+)?$")
    return F.when(looks_numeric, column.cast("double"))


def load_stations(spark: SparkSession, stations_path: str) -> DataFrame:
    """Read the station table and keep the keys plus STATIC_COLUMNS.

    Every column is read as text and cast here, so nothing depends on schema
    inference. A column the file does not have (under its own name or an
    alias) becomes null. The table is small and will be broadcast.
    """
    raw = spark.read.csv(stations_path, header=True)
    columns = [F.col("network"), F.col("station")]
    for name in STATIC_COLUMNS:
        source = next((c for c in (name,) + STATIC_ALIASES.get(name, ()) if c in raw.columns), None)
        if source is None:
            column = F.lit(None).cast("string")
        else:
            column = F.when(F.trim(F.col(source)) != "", F.trim(F.col(source)))
        if name not in STATIC_TEXT:
            column = _to_double(column)
        columns.append(column.alias(name))
    return raw.select(*columns).dropDuplicates(["network", "station"])


def drop_frozen(daily: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split into (thawed, frozen): frozen means ts_mean < FROZEN_BELOW_C.

    Notes
    -----
    - A row with no soil temperature (ts_mean is null) is KEPT: there is no
      evidence it was frozen, and soil moisture flagged frozen by ISMN is
      already gone (only "G" readings reach the daily table).
    - This runs BEFORE the lags, on purpose: a lag that points at a frozen
      day is then null, and the row is dropped as incomplete. A forecast
      never starts from a frozen-soil reading.
    """
    frozen = F.coalesce(F.col("ts_mean") < FROZEN_BELOW_C, F.lit(False))
    return daily.filter(~frozen), daily.filter(frozen)


def add_calendar(daily: DataFrame) -> DataFrame:
    """Add month, and day-of-year as a point on a circle.

        doy_sin = sin(2 pi doy / 365.25),  doy_cos = cos(2 pi doy / 365.25)

    The pair makes 31 December and 1 January neighbours; a plain day number
    puts them 364 apart.
    """
    angle = F.dayofyear("date") * (2 * math.pi / 365.25)
    return (daily.withColumn("month", F.month("date"))
                 .withColumn("doy_sin", F.sin(angle))
                 .withColumn("doy_cos", F.cos(angle)))


def add_lags(daily: DataFrame, lags: tuple[int, ...]) -> DataFrame:
    """Add <column>_lag<k> for every column in LAG_COLUMNS and k in `lags`.

    Notes
    -----
    - Calendar days: day_number = days since 1970-01-01, then a window
      partitioned by (network, station), ordered by day_number, with
      rangeBetween(-k, -k). That frame holds the row exactly k days back, or
      nothing, so a missing day gives null.
    - Worked example, k = 1, station has days 1, 2, 4 (day 3 was dropped):
          day 2 -> lag1 = day 1's value
          day 4 -> lag1 = null   (row-offset lag() would wrongly give day 2)
    - All the windows share one partitioning and ordering, so Spark sorts
      each station once: one shuffle for every lag column.
    """
    numbered = daily.withColumn("day_number", F.datediff(F.col("date"), F.lit("1970-01-01").cast("date")))
    by_station = Window.partitionBy("network", "station").orderBy("day_number")
    columns = [F.max(F.col(column)).over(by_station.rangeBetween(-k, -k)).alias(f"{column}_lag{k}")
               for column in LAG_COLUMNS if column in daily.columns
               for k in lags]
    return numbered.select("*", *columns).drop("day_number")


def add_static(features: DataFrame, stations: DataFrame) -> DataFrame:
    """Broadcast-join the station table on (network, station).

    A left join, so a station missing from the table keeps its rows with
    null static columns; report_counts() prints how many there are (it
    should be zero).
    """
    marked = stations.withColumn("has_static", F.lit(True))
    return (features.join(F.broadcast(marked), ["network", "station"], "left")
            .withColumn("has_static", F.coalesce(F.col("has_static"), F.lit(False))))


def assign_split(features: DataFrame) -> DataFrame:
    """Add `split` from a hash of (network, station). See the module docstring.

    Notes
    -----
    - Deterministic: the same station always lands in the same split, on any
      machine and in any run. No shuffle is needed.
    - With few stations the shares wobble: Colorado's 91 stations will not be
      exactly 70/20/10. report_counts() prints the station count per split.
    - Rare climate classes may be missing from val or test. For the
      classification stretch goal, stratify by class or group to main letters.
    """
    bucket = F.pmod(F.xxhash64("network", "station"), F.lit(SPLIT_BUCKETS))
    split = (F.when(bucket < TRAIN_BELOW, "train")
              .when(bucket < VAL_BELOW, "val")
              .otherwise("test"))
    return features.withColumn("split", split)


def drop_incomplete(features: DataFrame, required: tuple[str, ...]) -> tuple[DataFrame, DataFrame]:
    """Split into (complete, incomplete): incomplete has a null in `required`.

    `required` is TARGET and its lags. Precipitation and snow are left out:
    most stations lack one of them, and requiring all would drop most of the
    table. train_rf.py decides what to do with those nulls.
    """
    complete = F.lit(True)
    for column in required:
        complete = complete & F.col(column).isNotNull()
    return features.filter(complete), features.filter(~complete)


def write_features(features: DataFrame, out_dir: str) -> None:
    """Write partitioned by split."""
    (features.repartition("split").write.partitionBy("split")
             .mode("overwrite").parquet(out_dir))


def report_counts(daily: DataFrame, thawed: DataFrame, spark: SparkSession,
                  out_dir: str) -> dict[str, int]:
    """Print rows and stations at each step, and rows and stations per split."""
    def size(frame: DataFrame) -> tuple[int, int]:
        row = frame.agg(F.count("*").alias("rows"),
                        F.countDistinct("network", "station").alias("stations")).first()
        return int(row["rows"]), int(row["stations"])

    written = spark.read.parquet(out_dir)
    counts: dict[str, int] = {}
    for name, frame in (("daily", daily), ("thawed", thawed), ("complete", written)):
        counts[f"{name}_rows"], counts[f"{name}_stations"] = size(frame)
        print(f"{name:>9}  {counts[f'{name}_rows']:>12,} rows  {counts[f'{name}_stations']:>6,} stations")
    per_split = (written.groupBy("split")
                 .agg(F.count("*").alias("rows"),
                      F.countDistinct("network", "station").alias("stations"))
                 .collect())
    for row in sorted(per_split, key=lambda r: ("train", "val", "test").index(r["split"])):
        counts[f"{row['split']}_rows"], counts[f"{row['split']}_stations"] = row["rows"], row["stations"]
        share = 100.0 * row["rows"] / counts["complete_rows"] if counts["complete_rows"] else 0.0
        print(f"{row['split']:>9}  {row['rows']:>12,} rows  {row['stations']:>6,} stations  {share:5.1f}% of rows")
    counts["stations_without_static"] = (written.filter(~F.col("has_static"))
                                         .select("network", "station").distinct().count())
    print(f"stations with no row in the station table: {counts['stations_without_static']}")
    return counts


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("daily_dir", help="Daily Parquet from daily_aggregate.py.")
    parser.add_argument("stations", help="Station table csv with static columns.")
    parser.add_argument("out_dir", help="Features Parquet output directory.")
    parser.add_argument("--horizon", type=int, choices=HORIZONS, default=1,
                        help="Days ahead the forecast is made. Default 1 (tomorrow).")
    parser.add_argument("--keep-frozen", action="store_true",
                        help="Do not drop days with soil temperature below 0 C.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_spark()
    lags = lags_for(args.horizon)
    print(f"horizon {args.horizon} day(s): lags {lags}")

    daily = load_daily(spark, args.daily_dir)
    thawed = daily if args.keep_frozen else drop_frozen(daily)[0]
    features = add_lags(add_calendar(thawed), lags)
    features = add_static(features, load_stations(spark, args.stations))
    features = assign_split(features)
    required = (TARGET,) + tuple(f"{TARGET}_lag{k}" for k in lags)
    complete, _incomplete = drop_incomplete(features, required)

    write_features(complete, args.out_dir)
    report_counts(daily, thawed, spark, args.out_dir)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
