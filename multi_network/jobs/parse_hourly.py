"""Job A (stage 3): parse raw ISMN .stm files with PySpark and write Parquet.

Runs on the Spark cluster against HDFS, or in local mode on a laptop
(Colorado first: see local/run_colorado.sh).

Input
-----
RAW_GLOB   : .stm or .stm.gz files, e.g. hdfs:///ismn/north_america/raw/*/*/*.stm*
             Spark reads gzip directly. On the 36 GB cluster quota, North
             America must be uploaded gzipped (39.7 GB as plain text).
MANIFEST   : manifest.csv from stage 1 (one row per .stm file)

.stm "header + values" format
-----------------------------
line 1 (header, 9 tokens):
    CSE NETWORK STATION LAT LON ELEV DEPTH_FROM DEPTH_TO 'SENSOR'
other lines (data, 5 tokens):
    YYYY/MM/DD HH:MM VALUE ISMN_FLAGS ORIG_FLAG
    2022/11/03 01:00 0.115 D02 M
ISMN_FLAGS may hold several comma-joined codes, e.g. D01,D02,D03.
Timestamps are UTC.

Output (long format, one row per reading)
-----------------------------------------
file_path, network, station, variable, depth_from, depth_to, depth_layer,
instrument, hemisphere, region, ts, value, ismn_flags, orig_flag, year
partitioned by PARTITION_COLS (variable, year).

Scope
-----
The manifest decides what is in scope (region, hemisphere, networks, depth
layers: see build_manifest.py). Readings from files that are not in the
manifest are NOT errors when the manifest is scoped; see attach_metadata().

Invariant to check on every run
-------------------------------
    total lines - header lines = parsed rows + rejected rows
(blank lines, if any, are counted separately and taken off the total.)
A row needs at least MIN_TOKENS tokens, the same rule as prep/data_audit.py,
so "parsed rows" here and `rows` in audit_summary.csv should be equal.
On the committed Colorado sample: 2,307,389 - 182 = 2,307,207 rows,
of which 1,121,343 have ismn_flags == ["G"].

With a date window the invariant gains a term:
    total lines - header lines = parsed rows + rejected rows + rows outside the window

Date window
-----------
--start-date / --end-date are UTC days, both inclusive, the same meaning as
in the team's parse_raw_spark.py. The team window (doc/design.md) is
    --start-date 2016-12-01 --end-date 2026-11-30      3,652 days, 87,648 hours
--years FIRST LAST is the whole-calendar-year shortcut. It cannot express the
team window: 2017-2026 loses December 2016 and adds December 2026.

Usage:
    spark-submit jobs/parse_hourly.py RAW_GLOB MANIFEST OUT_DIR
        [--rejects-dir DIR]
        [--start-date YYYY-MM-DD] [--end-date YYYY-MM-DD] | [--years FIRST LAST]
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import Column
from pyspark.sql import functions as F

# A data line starts with a date; header lines start with the network name.
DATA_LINE_RE = r"^\d{4}/\d{2}/\d{2}\s"
# Last three path components = manifest key "<Network>/<Station>/<file>.stm".
# Taking only the tail avoids URL-encoding problems in the leading directories.
# A trailing ".gz" is allowed but left out of the captured key, so gzipped
# uploads still match the manifest's "<...>.stm" file_path.
FILE_PATH_RE = r"([^/]+/[^/]+/[^/]+\.stm)(?:\.gz)?$"
TS_FORMAT = "yyyy/MM/dd HH:mm"
# date, time, value, ISMN flags; the provider flag (5th token) may be absent.
MIN_TOKENS = 4

# Columns copied from the manifest onto every reading.
MANIFEST_KEYS = ["file_path", "network", "station", "variable",
                 "depth_from", "depth_to", "depth_layer", "instrument",
                 "hemisphere", "region"]
# Decided 2026-12-01: directories by variable and year. Later jobs read one
# variable or a few years and skip the rest. Region, network, station and
# depth stay ordinary columns (as directories they would make ~90,000 tiny files).
PARTITION_COLS = ["variable", "year"]
# Upper bound on rows per output file, so one (variable, year) folder does not
# become a single multi-GB file. Tune after the first Colorado run.
MAX_RECORDS_PER_FILE = 40_000_000


def build_spark(app_name: str = "ismn-parse-hourly") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def read_raw_lines(spark: SparkSession, raw_glob: str) -> DataFrame:
    """Read every line of every .stm file, tagged with the file it came from.

    Returns columns: line (string), uri (string).
    """
    return (spark.read.text(raw_glob)
            .withColumnRenamed("value", "line")
            .withColumn("uri", F.input_file_name()))


def tag_lines(raw: DataFrame) -> DataFrame:
    """Add the parsed columns to EVERY line (header and blank lines get nulls).

    Adds: is_data, file_path, ts, value, ismn_flags, orig_flag, n_tok.
    Built-in column functions only, so parsing stays in the JVM.

    Notes
    -----
    - input_file_name() may return a URL-encoded URI: the station folder
      "Lakefork#1" can arrive as "Lakefork%231". url_decode() undoes that and
      leaves an already-plain "#" alone. A literal "+" would be decoded to a
      space, so it is protected first. (Same problem the team's
      parse_raw_spark.py solves with unquote().)
    - try_to_timestamp / try_cast / get() return null on bad input instead of
      raising. Spark 4 raises by default (ANSI mode), and one malformed line
      must not kill the job: it becomes a reject.
    - A value of NaN is treated as missing.
    """
    decoded = F.expr("url_decode(regexp_replace(uri, '[+]', '%2B'))")
    value = F.expr("try_cast(get(tok, 2) AS double)")
    return (raw
            .withColumn("is_data", F.col("line").rlike(DATA_LINE_RE))
            .withColumn("tok", F.split(F.trim(F.col("line")), r"\s+"))
            .withColumn("file_path", F.regexp_extract(decoded, FILE_PATH_RE, 1))
            .withColumn("ts", F.expr(
                f"try_to_timestamp(concat_ws(' ', get(tok, 0), get(tok, 1)), '{TS_FORMAT}')"))
            .withColumn("value", F.when(~F.isnan(value), value))
            .withColumn("ismn_flags", F.split(F.expr("get(tok, 3)"), ","))
            .withColumn("orig_flag", F.expr("get(tok, 4)"))
            .withColumn("n_tok", F.size("tok"))
            .drop("tok"))


def reject_condition() -> Column:
    """True for a data line that cannot be used. Never null."""
    return ((F.col("n_tok") < MIN_TOKENS) | F.col("ts").isNull()
            | F.col("value").isNull())


def window_condition(start: date | None, end: date | None) -> Column:
    """True when ts lies in [start 00:00, end + 1 day 00:00). None = no limit.

    The bounds are written as strings and cast by Spark, so they are read in
    the session time zone (UTC). A Python datetime would be converted with
    the driver machine's local time zone instead.
    """
    condition = F.lit(True)
    if start is not None:
        condition = condition & (F.col("ts") >= F.lit(f"{start} 00:00:00").cast("timestamp"))
    if end is not None:
        condition = condition & (
            F.col("ts") < F.lit(f"{end + timedelta(days=1)} 00:00:00").cast("timestamp"))
    return condition


def parse_rows(raw: DataFrame) -> DataFrame:
    """Turn data lines into typed columns; header lines are filtered out.

    Returns columns: file_path, ts, value, ismn_flags, orig_flag, n_tok, line.
    """
    return (tag_lines(raw).filter(F.col("is_data"))
            .select("file_path", "ts", "value", "ismn_flags", "orig_flag", "n_tok", "line"))


def split_rejects(rows: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split parsed rows into (good, rejects).

    A row is rejected when n_tok < MIN_TOKENS, or ts is null, or value is
    null. Rejects keep the original line and file_path.
    """
    bad = reject_condition()
    good = rows.filter(~bad).drop("line", "n_tok")
    rejects = rows.filter(bad).select("file_path", "n_tok", "line")
    return good, rejects


def apply_window(good: DataFrame, start: date | None,
                 end: date | None) -> tuple[DataFrame, DataFrame]:
    """Add the `year` column and split into (inside, outside) the window.

    start and end are UTC days, both inclusive; None means no limit on that
    side (both None: keep everything, `outside` is empty). `outside` is only
    counted, never written.

        inside  <=>  start 00:00 <= ts < (end + 1 day) 00:00

    Notes
    -----
    - The upper bound is exclusive at end + 1 day, so 2026-11-30 23:00 is in
      and 2026-12-01 00:00 is out. Using ts <= end would drop the last day's
      hours 01:00-23:00.
    - year comes from ts (UTC). With the team window the year=2016 folder
      holds December only: 31 days, not a full year.
    - This is a row filter: every raw file is still read in full.
    """
    with_year = good.withColumn("year", F.year("ts"))
    condition = window_condition(start, end)
    return with_year.filter(condition), with_year.filter(~condition)


def load_manifest(spark: SparkSession, manifest_path: str) -> DataFrame:
    """Load the stage 1 manifest and keep only MANIFEST_KEYS.

    Every column is read as a string (no schema inference pass) and the three
    depth columns are cast to double. The table is small (one row per file),
    so it is broadcast in the join.
    """
    manifest = spark.read.csv(manifest_path, header=True).select(*MANIFEST_KEYS)
    for column in ("depth_from", "depth_to", "depth_layer"):
        manifest = manifest.withColumn(column, F.expr(f"try_cast({column} AS double)"))
    return manifest


def attach_metadata(good: DataFrame, manifest: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Join readings to the manifest on file_path.

    Returns (fact, orphans): `orphans` are readings whose file is missing
    from the manifest (left anti join), so nothing disappears silently.

    Notes
    -----
    - With a scoped manifest, out-of-scope files are expected to be orphans
      if the raw glob is wider than the scope (e.g. SCOPE=team reads every
      network's files but keeps SNOTEL and USCRN). Orphans are reported as
      counts per file; they are only a problem when the glob and the manifest
      are supposed to cover the same files.
    """
    fact = good.join(F.broadcast(manifest), "file_path").select(
        *MANIFEST_KEYS, "ts", "value", "ismn_flags", "orig_flag", "year")
    orphans = good.join(F.broadcast(manifest.select("file_path")), "file_path", "left_anti")
    return fact, orphans


def write_parquet(fact: DataFrame, out_dir: str) -> None:
    """Write the fact table partitioned by PARTITION_COLS.

    Notes
    -----
    - Without a repartition every input task writes its own file into every
      (variable, year) folder it touches. The raw read has one task per .stm
      file or more (2,123 for Colorado, 25,686 for North America), so that
      would be a flood of tiny files.
    - So: repartition by PARTITION_COLS first. This is the one full shuffle
      of the job (every row moves once). Then partitionBy on write, with
      maxRecordsPerFile = MAX_RECORDS_PER_FILE.
    - Skew: soil moisture and soil temperature folders are far larger than
      precipitation or snow. Check file sizes after the Colorado run.
    """
    (fact.repartition(*PARTITION_COLS)
         .write.partitionBy(*PARTITION_COLS)
         .option("maxRecordsPerFile", MAX_RECORDS_PER_FILE)
         .mode("overwrite").parquet(out_dir))


def report_counts(spark: SparkSession, raw: DataFrame, start: date | None,
                  end: date | None, out_dir: str) -> dict[str, int]:
    """Compute and print the row-count invariant from the module docstring.

    One aggregation over the raw lines gives every count that needs the text
    files. Fact rows and G-only rows come from reading the Parquet back,
    which is cheap. Orphans = in-window rows - fact rows.

    Returns the counts so they can go straight into the report.
    """
    tagged = tag_lines(raw)
    data = F.col("is_data")
    bad = reject_condition()
    inside = window_condition(start, end)

    def count_if(condition: Column) -> Column:
        return F.sum(F.when(condition, 1).otherwise(0))

    row = tagged.agg(
        F.count("*").alias("lines"),
        F.size(F.collect_set("uri")).alias("files"),   # combines per partition, unlike countDistinct
        count_if(F.trim(F.col("line")) == "").alias("blank_lines"),
        count_if(data).alias("data_lines"),
        count_if(data & bad).alias("rejects"),
        count_if(data & ~bad & inside).alias("in_window"),
        count_if(data & ~bad & ~inside).alias("outside_window"),
    ).first()
    counts = {name: int(row[name] or 0) for name in row.asDict()}
    counts["header_lines"] = counts["lines"] - counts["blank_lines"] - counts["data_lines"]

    written = spark.read.parquet(out_dir)
    counts["fact_rows"] = written.count()
    counts["good_flag_rows"] = written.filter(
        F.col("ismn_flags") == F.array(F.lit("G"))).count()
    counts["orphans"] = counts["in_window"] - counts["fact_rows"]

    for name in ("files", "lines", "header_lines", "blank_lines", "data_lines", "rejects",
                 "outside_window", "in_window", "orphans", "fact_rows", "good_flag_rows"):
        print(f"{name:>16}  {counts[name]:>14,}")
    balanced = (counts["data_lines"]
                == counts["rejects"] + counts["outside_window"] + counts["in_window"])
    print(f"invariant data lines = rejects + outside + in-window: {'OK' if balanced else 'BROKEN'}")
    if counts["header_lines"] != counts["files"]:
        print(f"note: {counts['header_lines']:,} non-data lines for {counts['files']:,} files "
              "(expected one header line per file)")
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
    parser.add_argument("raw_glob", help="Glob of raw .stm files.")
    parser.add_argument("manifest", help="Path to manifest.csv from stage 1.")
    parser.add_argument("out_dir", help="Parquet output directory.")
    parser.add_argument("--rejects-dir", default=None,
                        help="Where to write rejected and orphaned rows.")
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

    raw = read_raw_lines(spark, args.raw_glob)
    parsed, rejects = split_rejects(parse_rows(raw))
    good, _outside = apply_window(parsed, args.start, args.end)
    fact, orphans = attach_metadata(good, load_manifest(spark, args.manifest))

    write_parquet(fact, args.out_dir)
    if args.rejects_dir:
        rejects.write.mode("overwrite").parquet(f"{args.rejects_dir}/rejects")
        (orphans.groupBy("file_path").count()
                .write.mode("overwrite").parquet(f"{args.rejects_dir}/orphans"))

    report_counts(spark, raw, args.start, args.end, args.out_dir)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
