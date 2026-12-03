"""Job A (stage 3): parse raw ISMN .stm files with PySpark and write Parquet.

Runs on the Spark cluster against HDFS, or in local mode on a laptop
(Colorado first: see local/run_colorado.sh).

Input
-----
RAW_GLOB   : .stm or .stm.gz files, e.g. hdfs:///user/<you>/ismn/na/raw/*/*/*.stm*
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
On the committed Colorado sample: 2,307,389 - 182 = 2,307,207 rows,
of which 1,121,343 have ismn_flags == ["G"].

With --years the invariant gains a term:
    total lines - header lines = parsed rows + rejected rows + rows outside the window

Usage:
    spark-submit jobs/parse_hourly.py RAW_GLOB MANIFEST OUT_DIR
        [--rejects-dir DIR] [--years FIRST LAST]
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: F401  (used once the TODOs are filled in)

# A data line starts with a date; header lines start with the network name.
DATA_LINE_RE = r"^\d{4}/\d{2}/\d{2}\s"
# Last three path components = manifest key "<Network>/<Station>/<file>.stm".
# Taking only the tail avoids URL-encoding problems in the leading directories.
# A trailing ".gz" is allowed but left out of the captured key, so gzipped
# uploads still match the manifest's "<...>.stm" file_path.
FILE_PATH_RE = r"([^/]+/[^/]+/[^/]+\.stm)(?:\.gz)?$"
TS_FORMAT = "yyyy/MM/dd HH:mm"
EXPECTED_TOKENS = 5

# Columns copied from the manifest onto every reading.
MANIFEST_KEYS = ["file_path", "network", "station", "variable",
                 "depth_from", "depth_to", "depth_layer", "instrument",
                 "hemisphere", "region"]
# Decided 2026-12-01: directories by variable and year. Later jobs read one
# variable or a few years and skip the rest. Region, network, station and
# depth stay ordinary columns (as directories they would make ~90,000 tiny files).
PARTITION_COLS = ["variable", "year"]
# Upper bound on rows per output file, so one (variable, year) folder does not
# become a single multi-GB file. TODO: tune after the first Colorado run.
MAX_RECORDS_PER_FILE = 40_000_000


def build_spark(app_name: str = "ismn-parse-hourly") -> SparkSession:
    """Create the session with the timezone pinned to UTC."""
    # TODO: SparkSession.builder ... .config("spark.sql.session.timeZone", "UTC")
    raise NotImplementedError


def read_raw_lines(spark: SparkSession, raw_glob: str) -> DataFrame:
    """Read every line of every .stm file, tagged with the file it came from.

    Returns columns: line (string), uri (string).
    """
    # TODO: spark.read.text(raw_glob), rename "value" -> "line",
    #       add F.input_file_name() as "uri".
    raise NotImplementedError


def parse_rows(raw: DataFrame) -> DataFrame:
    """Turn data lines into typed columns; header lines are filtered out.

    Returns columns: file_path, ts, value, ismn_flags, orig_flag, n_tok, line.

    Notes
    -----
    - Use built-in column functions only (no Python UDF) so parsing stays in
      the JVM.
    - Split on runs of whitespace, not a single space.
    - input_file_name() returns a URL-encoded URI. Station folders such as
      "Lakefork#1" will arrive as "Lakefork%231", so decode the uri before
      extracting file_path or those files will never match the manifest.
    - Keep n_tok and the original line so bad rows can be diagnosed.
    """
    # TODO: filter with DATA_LINE_RE, split, regexp_extract(FILE_PATH_RE),
    #       to_timestamp(TS_FORMAT), cast value to double, split flags on ",".
    raise NotImplementedError


def split_rejects(rows: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split parsed rows into (good, rejects).

    A row is rejected when n_tok != EXPECTED_TOKENS, or ts is null, or value
    is null. Rejects keep the original line and file_path.
    """
    # TODO
    raise NotImplementedError


def apply_year_window(good: DataFrame,
                      years: tuple[int, int] | None) -> tuple[DataFrame, DataFrame]:
    """Add the `year` column and split into (inside, outside) the window.

    years = (first, last), inclusive, or None to keep everything (then
    `outside` is empty). `outside` is only counted, never written.

    Notes
    -----
    - year comes from ts, which is UTC. A reading at 2016-12-31 23:00 UTC
      belongs to 2016 even though it is already 2017 nowhere in North America.
    - This is a row filter: every raw file is still read in full.
    """
    # TODO: withColumn("year", F.year("ts")), then two filters.
    raise NotImplementedError


def load_manifest(spark: SparkSession, manifest_path: str) -> DataFrame:
    """Load the stage 1 manifest and keep only MANIFEST_KEYS.

    Notes
    -----
    - Give the csv an explicit schema or cast the depth columns to double.
    - It is small (one row per file), so it will be broadcast in the join.
    """
    # TODO
    raise NotImplementedError


def attach_metadata(good: DataFrame, manifest: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Join readings to the manifest on file_path.

    Returns (fact, orphans): `orphans` are readings whose file is missing
    from the manifest (left anti join), so nothing disappears silently.

    Notes
    -----
    - With a scoped manifest, out-of-scope files are expected to be orphans
      if the raw glob is wider than the scope. Report orphans as counts per
      file, and only treat them as a problem when the glob and the manifest
      are supposed to cover the same files.
    """
    # TODO: good.join(F.broadcast(manifest), "file_path") and the anti join.
    raise NotImplementedError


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
    # TODO: fact.repartition(*PARTITION_COLS).write.partitionBy(*PARTITION_COLS)
    #           .option("maxRecordsPerFile", MAX_RECORDS_PER_FILE)
    #           .mode("overwrite").parquet(out_dir)
    raise NotImplementedError


def report_counts(raw: DataFrame, good: DataFrame, rejects: DataFrame,
                  outside: DataFrame, orphans: DataFrame) -> dict[str, int]:
    """Compute and print the row-count invariant from the module docstring.

    `good` is the in-window rows, `outside` the rows dropped by --years.
    Returns the counts so they can go straight into the report.

    Notes
    -----
    - Each count() re-reads the raw files unless something is cached. Either
      cache the parsed rows, or compute all counts in one aggregation.
    - Compare `good + outside` with the `rows` total in the local audit's
      audit_summary.csv: two independent parsers should agree.
    """
    # TODO: lines, header lines, good, rejects, outside, orphans, G-only rows.
    raise NotImplementedError


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("raw_glob", help="Glob of raw .stm files.")
    parser.add_argument("manifest", help="Path to manifest.csv from stage 1.")
    parser.add_argument("out_dir", help="Parquet output directory.")
    parser.add_argument("--rejects-dir", default=None,
                        help="Where to write rejected and orphaned rows.")
    parser.add_argument("--years", type=int, nargs=2, metavar=("FIRST", "LAST"),
                        default=None,
                        help="Keep only readings in these years, inclusive.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_spark()

    raw = read_raw_lines(spark, args.raw_glob)
    parsed, rejects = split_rejects(parse_rows(raw))
    good, outside = apply_year_window(parsed, tuple(args.years) if args.years else None)
    fact, orphans = attach_metadata(good, load_manifest(spark, args.manifest))

    write_parquet(fact, args.out_dir)
    if args.rejects_dir:
        rejects.write.mode("overwrite").parquet(f"{args.rejects_dir}/rejects")
        orphans.write.mode("overwrite").parquet(f"{args.rejects_dir}/orphans")

    report_counts(raw, good, rejects, outside, orphans)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
