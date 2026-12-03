"""RNN stage 1 (Spark): daily table -> one row per forecast, holding its window.

SKETCH: written but not yet run. Expect small fixes on the first run.

Runs wherever the other Spark jobs run. Reads the SAME daily table as
jobs/build_features.py, so parse and daily are shared; only this last step
differs from the random forest path.

Input
-----
DAILY_DIR : Parquet from jobs/daily_aggregate.py (one row per station and day).

Output (one row per station and target day)
-------------------------------------------
network, station, date     date = the day being predicted, t
y                          soil moisture on day t                (the target)
last_sm                    soil moisture on day t - h, NaN if that day is
                           missing                               (persistence)
n_valid                    days in the window with soil moisture
x                          the window, flattened: LENGTH * 7 doubles,
                           oldest day first, 7 values per day in the order
                           CHANNELS + ("valid",). Missing values are NaN.
split                      train | val | test
partitioned by split.

The window
----------
With window length L and horizon h, the forecast for day t is made on day
t - h and sees the L days up to and including it:

    days  t-h-L+1 ... t-h   ->   x          (L rows of 7 values)
    day   t                 ->   y

    L = 30, h = 1:  x = days t-30 ... t-1
    L = 30, h = 7:  x = days t-36 ... t-7

Same rule as the forest: nothing newer than t - h may be used.

Why the calendar is filled in first
-----------------------------------
The daily table only has days that passed the coverage rule. A window of
"the previous 30 ROWS" would silently reach back further across a gap. So
every station is first reindexed to one row per calendar day between its
first and last day (missing days become rows of nulls). After that, 30 rows
back is exactly 30 days back, and a row-based window frame is correct.

Worked example, L = 3, h = 1, station has days 1, 2, 4, 5 (day 3 dropped):
    after reindexing: 1, 2, 3(null), 4, 5
    target day 5 -> x = days 2, 3, 4 = [v2, NaN, v4], valid = [1, 0, 1]
The `valid` channel tells the network which days are real.

Frozen days
-----------
The forest drops days with soil temperature below 0 C. Here a frozen day's
soil moisture is blanked (valid = 0) and the day can never be a target, but
its temperatures and snow stay in the window: they are real measurements
and tell the network the soil is frozen. --keep-frozen turns this off.

The split: NOT the forest's by default choice alone
---------------------------------------------------
--split-by station  hash(network, station) mod 10: 0-6 train, 7-8 val, 9 test.
                    The same rule as jobs/build_features.py, so a station is
                    on the same side in both experiments. Asks: does it work
                    at a station it has never seen?
--split-by time     by target date: before --val-start train, then val, from
                    --test-start test. Asks: does it work next year at the
                    same stations? This is the team design's "hold out 2026".
A val/test window may start inside the training period under the time split.
That is fine: those are past inputs, and no target day is shared.

Shuffle cost: one shuffle that groups rows by station. The table is small
(stations x days, under a million rows for the four states), but each output
row carries L * 7 doubles, so the OUTPUT is the big part: about 1.7 kB per
row at L = 30 before compression.

Usage:
    spark-submit rnn/build_sequences.py DAILY_DIR OUT_DIR
        [--length 30] [--horizon {1,3,7}] [--min-valid 0.5] [--keep-frozen]
        [--split-by {station,time}] [--val-start 2025-01-01] [--test-start 2026-01-01]
"""
from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

TARGET = "sm_mean"
# Order matters: train_gru.py reads channel 0 as soil moisture.
CHANNELS = ("sm_mean", "ts_mean", "ta_mean", "p_sum", "sd_mean", "sweq_mean")
VALUES_PER_DAY = len(CHANNELS) + 1                 # + the `valid` marker
HORIZONS = (1, 3, 7)
FROZEN_BELOW_C = 0.0
STATION = ["network", "station"]

# Station split, identical to jobs/build_features.py.
SPLIT_BUCKETS = 10
TRAIN_BELOW = 7
VAL_BELOW = 9


def build_spark(app_name: str = "ismn-build-sequences") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def full_calendar(daily: DataFrame) -> DataFrame:
    """One row per station and calendar day from its first to its last day.

    Days missing from the daily table become rows whose values are all null.
    """
    spans = daily.groupBy(*STATION).agg(F.min("date").alias("first"),
                                        F.max("date").alias("last"))
    days = spans.select(*STATION, F.explode(F.sequence("first", "last")).alias("date"))
    return days.join(daily.select(*STATION, "date", *CHANNELS), [*STATION, "date"], "left")


def mark_valid(calendar: DataFrame, keep_frozen: bool) -> DataFrame:
    """Blank soil moisture on frozen days and add `valid` (1.0 or 0.0).

    valid = 1 when the day has a usable soil moisture value. A day with no
    soil temperature is not treated as frozen (same choice as the forest).
    """
    soil_moisture = F.col(TARGET)
    if not keep_frozen:
        frozen = F.coalesce(F.col("ts_mean") < FROZEN_BELOW_C, F.lit(False))
        soil_moisture = F.when(~frozen, soil_moisture)
    return (calendar.withColumn(TARGET, soil_moisture)
                    .withColumn("valid", F.col(TARGET).isNotNull().cast("double")))


def add_windows(calendar: DataFrame, length: int, horizon: int) -> DataFrame:
    """Add x, n_valid and last_sm to every row. Rows are calendar days.

    Frame for target day t: rows -(h + L - 1) ... -h, i.e. days t-h-L+1 ... t-h.
    collect_list over an ordered row frame returns the days oldest first.
    Nulls are written as NaN so every day contributes exactly 7 numbers
    (collect_list would skip a null element, shifting the days).
    """
    not_a_number = F.lit(float("nan"))
    day_vector = F.array(*[F.coalesce(F.col(c).cast("double"), not_a_number) for c in CHANNELS],
                         F.col("valid"))
    by_station = Window.partitionBy(*STATION).orderBy("date")
    window = by_station.rowsBetween(-(horizon + length - 1), -horizon)
    issue_day = by_station.rowsBetween(-horizon, -horizon)
    return (calendar
            .withColumn("day_vector", day_vector)
            .withColumn("x", F.flatten(F.collect_list("day_vector").over(window)))
            .withColumn("n_valid", F.sum("valid").over(window))
            .withColumn("last_sm", F.coalesce(F.max(TARGET).over(issue_day), not_a_number))
            .drop("day_vector"))


def keep_usable(windows: DataFrame, length: int, min_valid: float) -> DataFrame:
    """Keep rows that can be trained on.

    - the target day has soil moisture (valid = 1);
    - the window is complete: L days exist before it (drops each station's
      first h + L - 1 days);
    - at least `min_valid` of the window's days have soil moisture. A window
      of nothing but gaps teaches the network nothing.
    """
    return (windows
            .filter(F.col("valid") == 1.0)
            .filter(F.size("x") == length * VALUES_PER_DAY)
            .filter(F.col("n_valid") >= min_valid * length)
            .select(*STATION, "date", F.col(TARGET).alias("y"), "last_sm", "n_valid", "x"))


def assign_split(rows: DataFrame, split_by: str, val_start: date, test_start: date) -> DataFrame:
    """Add `split`. See "The split" in the module docstring."""
    if split_by == "station":
        bucket = F.pmod(F.xxhash64(*STATION), F.lit(SPLIT_BUCKETS))
        split = (F.when(bucket < TRAIN_BELOW, "train")
                  .when(bucket < VAL_BELOW, "val").otherwise("test"))
    else:
        day = F.col("date")
        split = (F.when(day < F.lit(str(val_start)).cast("date"), "train")
                  .when(day < F.lit(str(test_start)).cast("date"), "val").otherwise("test"))
    return rows.withColumn("split", split)


def write_sequences(rows: DataFrame, out_dir: str) -> None:
    """Write partitioned by split."""
    rows.repartition("split").write.partitionBy("split").mode("overwrite").parquet(out_dir)


def report_counts(spark: SparkSession, out_dir: str) -> None:
    """Print rows and stations per split, read back from what was written."""
    written = spark.read.parquet(out_dir)
    for row in (written.groupBy("split")
                .agg(F.count("*").alias("rows"),
                     F.countDistinct(*STATION).alias("stations"),
                     F.avg("n_valid").alias("mean_valid_days"),
                     F.avg(F.isnan("last_sm").cast("double")).alias("share_no_last_sm"))
                .orderBy("split").collect()):
        print(f"{row['split']:>6}  {row['rows']:>10,} rows  {row['stations']:>5,} stations  "
              f"mean valid days {row['mean_valid_days']:.1f}  "
              f"no last value {100 * row['share_no_last_sm']:.1f}%")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("daily_dir", help="Daily Parquet from jobs/daily_aggregate.py.")
    parser.add_argument("out_dir", help="Sequences Parquet output directory.")
    parser.add_argument("--length", type=int, default=30, help="Window length L in days.")
    parser.add_argument("--horizon", type=int, choices=HORIZONS, default=1,
                        help="Days ahead the forecast is made. Default 1.")
    parser.add_argument("--min-valid", type=float, default=0.5,
                        help="Smallest share of window days with soil moisture.")
    parser.add_argument("--keep-frozen", action="store_true",
                        help="Do not blank soil moisture on days below 0 C.")
    parser.add_argument("--split-by", choices=("station", "time"), default="station")
    parser.add_argument("--val-start", type=date.fromisoformat, default=date(2025, 1, 1),
                        help="Time split: first target day in val.")
    parser.add_argument("--test-start", type=date.fromisoformat, default=date(2026, 1, 1),
                        help="Time split: first target day in test.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_spark()

    daily = spark.read.parquet(args.daily_dir)
    calendar = mark_valid(full_calendar(daily), args.keep_frozen)
    rows = keep_usable(add_windows(calendar, args.length, args.horizon),
                       args.length, args.min_valid)
    rows = assign_split(rows, args.split_by, args.val_start, args.test_start)

    write_sequences(rows, args.out_dir)
    print(f"length {args.length}, horizon {args.horizon}, split by {args.split_by}")
    report_counts(spark, args.out_dir)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
