"""GRU step 1 (Spark, on the cluster): one small table for the GPU box.

Needs to exist already:
    DATA/daily_wide/             from ../preprocess.py
    INGEST/station_locations/, INGEST/station_metadata/
    splits/stations.json

    spark-submit pipeline/rnn/jobs/export.py INGEST DATA

Writes:
    DATA/rnn_daily/    one Parquet file: every station-day with its readings, the station's
                       attributes, its season and its split group

No windows are built here: a 30-day window per station-day would copy every value 30
times. The table is a few hundred thousand rows, so the GPU box holds it in memory and
slices windows out of it (data.py).
"""
import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "jobs"))    # pipeline/jobs/
from common import start_spark, stop_if_missing, stop_if_present                    # noqa: E402
from preprocess import STATION, calendar_columns, load_station_attributes, split_columns  # noqa: E402

DAILY_READINGS = ["sm_mean", "ts_mean", "ta_mean", "p_sum", "sd_mean", "sweq_mean"]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("ingest")
    parser.add_argument("data")
    args = parser.parse_args()
    ingest, data = args.ingest.rstrip("/"), args.data.rstrip("/")
    daily_path = f"{data}/daily_wide"

    spark = start_spark("ismn-rnn-export")
    stop_if_missing(spark, [daily_path, f"{ingest}/station_locations", f"{ingest}/station_metadata"])
    stop_if_present(spark, [f"{data}/rnn_daily"])

    station_group, _ = split_columns()          # the time group is set on the GPU box, from the target day
    season = calendar_columns()[-1]
    table = (spark.read.parquet(daily_path)
             .select(*STATION, "date", *DAILY_READINGS)
             .join(F.broadcast(load_station_attributes(spark, ingest)), STATION, "left")
             .select("*", station_group, season))
    stations_not_in_split = (table.filter(F.col("station_group") == "unassigned")
                             .select(*STATION).distinct().count())
    if stations_not_in_split:
        raise SystemExit(f"{stations_not_in_split} stations are not in splits/stations.json")

    # One file, in station and day order: pandas reads it once, whole.
    (table.coalesce(1).sortWithinPartitions(*STATION, "date")
     .write.mode("errorifexists").parquet(f"{data}/rnn_daily"))
    print("rows written:", spark.read.parquet(f"{data}/rnn_daily").count())
    spark.stop()


if __name__ == "__main__":
    main()
