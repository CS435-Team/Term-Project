"""Job C (stage 5): daily table -> model-ready features with the team split labels.

Runs on the Spark cluster.

Input
-----
DAILY_DIR : the daily_wide/ Parquet from clean_daily_spark.py (task #5, run with
            --sensor-policy concatenate): one row per network, station, date,
            with sm_mean, ts_mean, ta_mean, p_sum, sd_mean, sweq_mean and more.
            Frozen hours are already removed there, hour by hour.
            About half its rows are weather-only days with a null sm_mean;
            they feed the weather lags and are dropped once the lags exist.
STATIONS  : the ingest output folder (task #4). Two tables are read from it:
            station_locations/  network, station, lat, lon, elev
            station_metadata/   long form, one row per station and quantity
                                (soil texture per layer, land cover per year,
                                climate class per version)

Output (one row per station and day that has a target and its lags)
-------------------------------------------------------------------
keys     : network, station, date, year, station_group, time_group
target   : sm_mean                         (TARGET)
lags     : <column>_lag<k>                 exact calendar lags, see POINT_LAGS
           sm_mean_lag<k>_fill, _age       nearest older value and how stale, k in FILL_REACH
           p_sum_<k>d                      rain total over the k days before the forecast
flags    : strict_ok                       exact sm_mean lags 1, 3, 7 all present
           fill_ok                         filled sm_mean lags 3 and 7 both present
           has_precip, has_snow            0 = the value was filled with 0
calendar : month, doy_sin, doy_cos, season (DJF | MAM | JJA | SON)
static   : latitude, longitude, elevation, climate_kg, landcover,
           clay_fraction, sand_fraction, silt_fraction
partitioned by station_group (train | val | test) and time_group (train | test).
Same-day columns of the daily table (sm_min, sm_max, ts_mean, ...) are NOT
written: the only value from day d in a row is the target.

The split
---------
Labels come from the team's split (issue #8): scripts/splits.py and
splits/stations.json. Nothing is decided here.
    station_group : train | val | test, whole stations
    time_group    : test from 2026-01-01, by the day being PREDICTED (`date`);
                    2025-12-25 to 12-31 is a gap and those rows are dropped
Training rows are station_group = train and time_group = train. See
splits/README.md for the other four sets.

Lags and missing days
---------------------
A lag of k days must mean "the value k calendar days earlier", not "k rows
earlier". After the coverage filter a station has missing days, so a
row-offset lag() would silently reach further back. See add_lags().

Shuffle cost: one shuffle that groups rows by station (a few million rows),
plus a broadcast join with the station table (about a thousand rows).

Report (--report-dir, a normal folder on the driver's disk)
-----------------------------------------------------------
counts.csv          rows and stations at each step, rows dropped and why, per split
rows_by_season.csv  network, season, split: rows, strict_ok, fill_ok, has_precip, has_snow
null_rates.csv      network, column: share of written rows that are null
fill_age.csv        network, lag, age: how often a filled lag was exact or borrowed
run_info.json       settings, Spark version, master, seconds
The same counts are always printed.

Usage:
    spark-submit jobs/build_features.py DAILY_DIR STATIONS OUT_DIR
        [--horizon 1] [--report-dir DIR]
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from pathlib import Path
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

TARGET = "sm_mean"
LAGS = (1, 3, 7)                                   # days, from the proposal
# column -> exact calendar lags to build. Snow gets lag 1 only (not in the issue).
POINT_LAGS = {
    "sm_mean": LAGS,
    "ts_mean": LAGS,
    "ta_mean": LAGS,
    "sd_mean": (1,),
    "sweq_mean": (1,),
}
# sm_mean lag -> how many extra days back the filled version may reach.
# Lag 1 is absent on purpose: it is never filled.
FILL_REACH = {3: 3, 7: 3}
PRECIP = "p_sum"
PRECIP_SUM_DAYS = (1, 3, 7)                        # totals ending the day before the forecast
SNOW_LAG_COLUMNS = ("sd_mean_lag1", "sweq_mean_lag1")
EPOCH = "1970-01-01"                               # day numbers count from here
KEYS = ("network", "station", "date", "year")      # daily columns that pass straight through

# Which version of each static attribute to use (station_metadata keeps them all).
SOIL_LAYER_M = (0.0, 0.3)                          # the layer holding the 5 cm target
CLIMATE_SOURCE = "koeppen_geiger_2017"
LANDCOVER_SOURCE = "CCI_landcover_2010"
SEASONS = {"DJF": (12, 1, 2), "MAM": (3, 4, 5), "JJA": (6, 7, 8), "SON": (9, 10, 11)}

REPO_ROOT = Path(__file__).resolve().parents[1]     # holds scripts/ and splits/
SPLIT_STATIONS = REPO_ROOT / "splits" / "stations.json"
SPLIT_COLUMNS = ("station_group", "time_group")

# Columns this job reads from daily_wide/.
DAILY_COLUMNS = KEYS + tuple(POINT_LAGS) + (PRECIP,)

STATIC_COLUMNS = ("latitude", "longitude", "elevation", "climate_kg", "landcover",
                  "clay_fraction", "sand_fraction", "silt_fraction")
FLAGS = ("strict_ok", "fill_ok", "has_precip", "has_snow")   # counted in the report


def build_spark(app_name: str = "ismn-build-features") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def load_daily(spark: SparkSession, daily_dir: str) -> DataFrame:
    """Read the daily table, and stop early if it is not daily_wide/.

    The same task #5 output folder also holds daily_by_station/ (long form),
    which has none of these columns.
    """
    daily = spark.read.parquet(daily_dir)
    missing = sorted(set(DAILY_COLUMNS) - set(daily.columns))
    if missing:
        raise ValueError(f"{daily_dir} is not a daily_wide/ table: missing {missing}")
    return daily


def check_one_row_per_day(daily: DataFrame) -> None:
    """Stop if a station has two rows for one day: the lag windows assume one."""
    repeats = daily.groupBy("network", "station", "date").count().filter("count > 1").count()
    if repeats:
        raise ValueError(f"{repeats} station-days have more than one row in the daily table")


def load_stations(spark: SparkSession, stations_path: str) -> DataFrame:
    """Build one row per station with the keys plus STATIC_COLUMNS.

    station_metadata is long: several rows per quantity (two soil layers,
    three land-cover years, two climate versions). Each static column picks
    one of them, named by SOIL_LAYER_M, LANDCOVER_SOURCE and CLIMATE_SOURCE.
    The result is a few hundred rows and is broadcast in add_static().
    """
    keys = ["network", "station"]
    # One station can show slightly different header values across its sensor
    # files; min() picks one the same way every run.
    locations = (spark.read.parquet(f"{stations_path}/station_locations")
                 .groupBy(*keys)
                 .agg(F.min("lat").alias("latitude"),
                      F.min("lon").alias("longitude"),
                      F.min("elev").alias("elevation")))

    top, bottom = SOIL_LAYER_M
    in_layer = ((F.abs(F.col("depth_from") - top) < 1e-6)
                & (F.abs(F.col("depth_to") - bottom) < 1e-6))

    def soil(quantity: str):
        return F.max(F.when((F.col("quantity") == quantity) & in_layer,
                            F.col("value").cast("double")))

    def category(quantity: str, source: str):
        return F.max(F.when((F.col("quantity") == quantity)
                            & (F.col("source_name") == source), F.col("value")))

    static = (spark.read.parquet(f"{stations_path}/station_metadata")
              .groupBy(*keys)
              .agg(soil("clay fraction").alias("clay_fraction"),
                   soil("sand fraction").alias("sand_fraction"),
                   soil("silt fraction").alias("silt_fraction"),
                   category("climate classification", CLIMATE_SOURCE).alias("climate_kg"),
                   category("land cover classification", LANDCOVER_SOURCE).alias("landcover")))

    return locations.join(static, keys, "left").select(*keys, *STATIC_COLUMNS)


def add_calendar(daily: DataFrame) -> DataFrame:
    """Add month, season, and day-of-year as a point on a circle.

        doy_sin = sin(2 pi doy / 365.25),  doy_cos = cos(2 pi doy / 365.25)

    The pair makes 31 December and 1 January neighbours; a plain day number
    puts them 364 apart.
    """
    month = F.month("date")
    angle = F.lit(2.0 * math.pi) * F.dayofyear("date") / F.lit(365.25)
    season = F.lit(None).cast("string")
    for name, months in SEASONS.items():
        season = F.when(month.isin(*months), F.lit(name)).otherwise(season)
    return (daily.withColumn("month", month)
            .withColumn("doy_sin", F.sin(angle))
            .withColumn("doy_cos", F.cos(angle))
            .withColumn("season", season))


def add_lags(daily: DataFrame, horizon: int = 1) -> DataFrame:
    """Add exact lags, filled lags with their age, rain totals and strict_ok.

    Row d is the day being predicted. The forecast is made `horizon` days
    earlier, so the newest day a feature may use is d - horizon. With
    shift = horizon - 1, every lag k reads day d - shift - k:

        <c>_lag<k>            value on day d - shift - k, null if that day is missing
        sm_mean_lag<k>_fill   value on day d - shift - k - a, with a the smallest
                              0..FILL_REACH[k] that has a value
        sm_mean_lag<k>_age    that a (0 = exact, null = nothing in reach)
        p_sum_<k>d            sum over days d - shift - k .. d - shift - 1, null
                              unless all k days are present
        strict_ok             every exact sm_mean lag in LAGS is present
        fill_ok               every filled sm_mean lag is present

    Needs one row per (network, station, date). All windows share one
    partitioning and ordering, so this is one shuffle and one sort.

    Worked example, horizon 1, k = 1, station has days 1, 2, 4 (day 3 missing):
        day 2 -> lag1 = day 1's value
        day 4 -> lag1 = null   (a row-offset lag() would wrongly give day 2)
    """
    shift = horizon - 1
    day = F.datediff(F.col("date"), F.to_date(F.lit(EPOCH)))

    def frame(lo: int, hi: int):
        return (Window.partitionBy("network", "station").orderBy(day)
                .rangeBetween(lo, hi))

    new = []
    for column, lags in POINT_LAGS.items():
        for k in lags:
            # The frame holds the single day d - shift - k, or nothing.
            new.append(F.max(column).over(frame(-(shift + k), -(shift + k)))
                       .alias(f"{column}_lag{k}"))

    for k, reach in FILL_REACH.items():
        w = frame(-(shift + k + reach), -(shift + k))
        # Rows in the frame are in day order, so last non-null = most recent.
        source_day = F.max(F.when(F.col(TARGET).isNotNull(), day)).over(w)
        new.append(F.last(TARGET, ignorenulls=True).over(w)
                   .alias(f"{TARGET}_lag{k}_fill"))
        new.append(((day - (shift + k)) - source_day).alias(f"{TARGET}_lag{k}_age"))

    for k in PRECIP_SUM_DAYS:
        w = frame(-(shift + k), -(shift + 1))
        # sum() skips missing days, so demand all k of them.
        new.append(F.when(F.count(PRECIP).over(w) == k, F.sum(PRECIP).over(w))
                   .alias(f"{PRECIP}_{k}d"))

    out = daily.select("*", *new)
    strict = F.lit(True)
    for k in LAGS:
        strict = strict & F.col(f"{TARGET}_lag{k}").isNotNull()
    filled = F.lit(True)
    for k in FILL_REACH:
        filled = filled & F.col(f"{TARGET}_lag{k}_fill").isNotNull()
    return out.withColumn("strict_ok", strict).withColumn("fill_ok", filled)


def add_indicators(features: DataFrame) -> DataFrame:
    """Add has_precip and has_snow, and put 0 where the value is missing.

    - has_precip = the longest rain total is present. The windows are nested,
      so the shorter totals are present too. Otherwise all totals become 0.
    - has_snow   = both snow lags are present. Otherwise both become 0.
    Covers a network that never measures the variable and a gap at one that does.
    """
    rain = [f"{PRECIP}_{k}d" for k in PRECIP_SUM_DAYS]
    has_precip = F.col(f"{PRECIP}_{max(PRECIP_SUM_DAYS)}d").isNotNull()
    has_snow = F.lit(True)
    for column in SNOW_LAG_COLUMNS:
        has_snow = has_snow & F.col(column).isNotNull()

    out = (features.withColumn("has_precip", has_precip.cast("int"))
           .withColumn("has_snow", has_snow.cast("int")))
    for column in rain:
        out = out.withColumn(column, F.when(F.col("has_precip") == 1, F.col(column))
                             .otherwise(F.lit(0.0)))
    for column in SNOW_LAG_COLUMNS:
        out = out.withColumn(column, F.when(F.col("has_snow") == 1, F.col(column))
                             .otherwise(F.lit(0.0)))
    return out


def add_static(features: DataFrame, stations: DataFrame) -> DataFrame:
    """Broadcast-join the station table on (network, station).

    Count stations that find no match: they should be zero.
    """
    keys = ["network", "station"]
    unmatched = features.select(*keys).distinct().join(stations, keys, "left_anti").count()
    print(f"stations with no static row: {unmatched}")
    return features.join(F.broadcast(stations), keys, "left")


def _team_splits():
    """Import scripts/splits.py. spark-submit puts jobs/ on the path, not the repo root."""
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from scripts import splits
    return splits


def assign_split(features: DataFrame) -> DataFrame:
    """Add station_group and time_group with the team's add_split_labels().

    Labelled by `date`, the day being predicted, as splits/README.md asks.
    A row predicting 2026-01-06 from late-December inputs is a test row.
    """
    return _team_splits().add_split_labels(features, "date", str(SPLIT_STATIONS))


def drop_gap(features: DataFrame) -> DataFrame:
    """Drop the gap rows: those predicting 2025-12-25 to 12-31."""
    return features.filter(F.col("time_group") != "gap")


def drop_incomplete(features: DataFrame, required: tuple[str, ...]) -> DataFrame:
    """Drop rows with a null in `required`.

    `required` is TARGET and its lag 1. Lags 3 and 7 are not required here:
    strict_ok marks the rows that have them exactly, and the _fill columns
    cover the rest, so both variants train from this one table.
    """
    complete = F.lit(True)
    for column in required:
        complete = complete & F.col(column).isNotNull()
    return features.filter(complete)


def drop_same_day(features: DataFrame, daily_columns: list[str]) -> DataFrame:
    """Drop every daily-table column except the keys and the target.

    What is left from day d is the target alone. Everything else in the row
    was built from earlier days (lags, totals) or does not change (calendar,
    static attributes).
    """
    same_day = [c for c in daily_columns if c not in KEYS and c != TARGET]
    return features.drop(*same_day)


def write_features(features: DataFrame, out_dir: str) -> None:
    """Write partitioned by the split labels. Refuses to write over an existing folder."""
    features.write.mode("errorifexists").partitionBy(*SPLIT_COLUMNS).parquet(out_dir)


def _ones(column: str):
    """How many rows have the flag set."""
    return F.sum(F.col(column).cast("int")).alias(column)


def report_counts(daily: DataFrame, labelled: DataFrame,
                  complete: DataFrame) -> dict[str, int]:
    """Print rows and stations at each step, and rows and stations per split.

    `labelled` has the target and lag 1 but still holds the gap rows;
    `complete` is what was written.

    Also the sizes of the two training sets: strict_ok rows (drop model) and
    fill_ok rows (fill model).
    """
    counts: dict[str, int] = {}

    def size(name: str, table: DataFrame) -> None:
        row = table.agg(F.count(F.lit(1)).alias("rows"),
                        F.countDistinct("network", "station").alias("stations")).first()
        counts[f"{name}_rows"], counts[f"{name}_stations"] = row["rows"], row["stations"]
        print(f"{name:<22}{row['rows']:>12,} rows {row['stations']:>6,} stations")

    size("daily", daily)
    # daily_wide/ keeps weather-only days, so "no target" is the large drop.
    size("with target", daily.filter(F.col(TARGET).isNotNull()))
    size("with target and lag 1", labelled)
    size("written", complete)
    counts["dropped_no_target_rows"] = counts["daily_rows"] - counts["with target_rows"]
    counts["dropped_no_lag1_rows"] = (counts["with target_rows"]
                                      - counts["with target and lag 1_rows"])
    counts["dropped_gap_rows"] = counts["with target and lag 1_rows"] - counts["written_rows"]
    print(f"dropped, no target     {counts['dropped_no_target_rows']:>12,} rows")
    print(f"dropped, no lag 1      {counts['dropped_no_lag1_rows']:>12,} rows")
    print(f"dropped, in the gap    {counts['dropped_gap_rows']:>12,} rows")

    per_split = (complete.groupBy(*SPLIT_COLUMNS)
                 .agg(F.count(F.lit(1)).alias("rows"),
                      F.countDistinct("network", "station").alias("stations"),
                      *[_ones(c) for c in FLAGS])
                 .orderBy(*SPLIT_COLUMNS).collect())
    for row in per_split:
        name = f"{row['station_group']}/{row['time_group']}"
        print(f"stations={row['station_group']:<6}time={row['time_group']:<6}"
              f"{row['rows']:>12,} rows {row['stations']:>6,} stations  "
              + "  ".join(f"{c}={row[c]:,}" for c in FLAGS))
        for c in ("rows", "stations") + FLAGS:
            counts[f"{name}_{c}"] = row[c]
    return counts


def quality_tables(complete: DataFrame) -> dict[str, tuple[list[str], list[dict]]]:
    """Small tables describing the written rows: file name -> (columns, rows).

    Three aggregations over the cached table; each result is a few hundred rows.
    """
    flags = list(FLAGS)
    season_keys = ["network", "season", *SPLIT_COLUMNS]
    by_season = [r.asDict() for r in complete.groupBy(*season_keys)
                 .agg(F.count(F.lit(1)).alias("rows"), *[_ones(c) for c in flags])
                 .orderBy(*season_keys).collect()]

    checked = [c for c in complete.columns if c not in KEYS + SPLIT_COLUMNS]
    null_rates = []
    for r in (complete.groupBy("network")
              .agg(F.count(F.lit(1)).alias("rows"),
                   *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in checked])
              .orderBy("network").collect()):
        for c in checked:
            null_rates.append({"network": r["network"], "column": c, "rows": r["rows"],
                               "nulls": r[c], "null_share": r[c] / r["rows"]})

    fill_age = []
    for k in FILL_REACH:
        age = f"{TARGET}_lag{k}_age"
        for r in complete.groupBy("network", age).count().orderBy("network", age).collect():
            fill_age.append({"network": r["network"], "lag": k, "age": r[age],
                             "rows": r["count"]})

    return {
        "rows_by_season.csv": (season_keys + ["rows"] + flags, by_season),
        "null_rates.csv": (["network", "column", "rows", "nulls", "null_share"], null_rates),
        "fill_age.csv": (["network", "lag", "age", "rows"], fill_age),
    }


def write_report(report_dir: str, counts: dict[str, int],
                 tables: dict[str, tuple[list[str], list[dict]]], info: dict) -> None:
    """Write the report files of the module docstring to a local folder."""
    out = Path(report_dir)
    out.mkdir(parents=True, exist_ok=True)
    tables = dict(tables, **{"counts.csv": (["name", "value"],
                                            [{"name": k, "value": v} for k, v in counts.items()])})
    for name, (columns, rows) in tables.items():
        with (out / name).open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)
    (out / "run_info.json").write_text(json.dumps(info, indent=2) + "\n")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("daily_dir", help="daily_wide/ Parquet from clean_daily_spark.py.")
    parser.add_argument("stations", help="Ingest output folder holding station_locations/ "
                        "and station_metadata/.")
    parser.add_argument("out_dir", help="Features Parquet output directory.")
    parser.add_argument("--horizon", type=int, default=1, choices=(1, 3, 7),
                        help="Days ahead being predicted.")
    parser.add_argument("--report-dir", default=None,
                        help="Local folder for counts.csv, null_rates.csv and the other "
                             "report tables.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    started = perf_counter()
    spark = build_spark()

    daily = load_daily(spark, args.daily_dir)
    check_one_row_per_day(daily)
    features = add_indicators(add_lags(add_calendar(daily), args.horizon))
    features = add_static(features, load_stations(spark, args.stations))
    features = assign_split(features)
    labelled = drop_incomplete(features, (TARGET, f"{TARGET}_lag1"))
    # Small table, used several times: leak check, write, counts.
    labelled = drop_same_day(labelled, daily.columns).cache()
    complete = drop_gap(labelled)
    _team_splits().check_no_leak(complete, "date")   # also stops on an unknown station

    write_features(complete, args.out_dir)
    counts = report_counts(daily, labelled, complete)
    if args.report_dir:
        info = dict(vars(args), fill_reach=FILL_REACH, soil_layer_m=SOIL_LAYER_M,
                    climate_source=CLIMATE_SOURCE, landcover_source=LANDCOVER_SOURCE,
                    spark_version=spark.version, master=spark.sparkContext.master,
                    seconds=round(perf_counter() - started, 1))
        write_report(args.report_dir, counts, quality_tables(complete), info)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
