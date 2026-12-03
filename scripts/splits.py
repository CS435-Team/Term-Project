import json
from pyspark.sql import functions as F

TEST_START = "2026-01-01"
GAP_START = "2025-12-25"

def add_split_labels(df, target_date_col, stations_path="splits/stations.json"):
    """Add station_group and time_group to any table that has network, station,
    and a target date column (the day being PREDICTED)."""
    with open(stations_path) as f:
        s = json.load(f)
    sid = F.concat_ws(":", "network", "station")
    t = F.to_date(F.col(target_date_col))
    return (df
        .withColumn("station_group",
            F.when(sid.isin(s["test"]), "test")
             .when(sid.isin(s["val"]), "val")
	     .when(sid.isin(s["train"]), "train")
             .otherwise("unassigned"))
        .withColumn("time_group",
            F.when(t >= TEST_START, "test")
             .when(t >= GAP_START, "gap")
             .otherwise("train")))

def check_no_leak(df, target_date_col):
    """Stop the run if any training row predicts a date in the gap or 2026."""
    bad = df.filter((F.col("time_group") == "train") &
                    (F.to_date(F.col(target_date_col)) >= GAP_START)).count()
    assert bad == 0, f"{bad} training rows have targets in the gap/test period"
    unk = df.filter(F.col("station_group") == "unassigned").count()
    assert unk == 0, f"{unk} rows from stations not in stations.json"
