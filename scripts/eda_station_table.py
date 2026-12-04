"""Issue #7, step 1: save one row per station (location + split) to a small CSV.

Run from the repo folder on albany:
    python scripts/eda_station_table.py southwest-parquet
Writes figures/eda/stations.csv, which the map script reads.
"""
import csv
import json
import os
import sys
from collections import Counter

from pyspark.sql import SparkSession, functions as F

base = sys.argv[1] if len(sys.argv) > 1 else "southwest-parquet"
spark = SparkSession.builder.appName("eda-stations").getOrCreate()

# 1. One row per station, with its climate letter. A station can be listed a few times (one per sensor),
#    so we average its coordinates into a single point.
locs = (spark.read.parquet(f"{base}/station_locations")
        .groupBy("network", "station")
        .agg(F.avg("lat").alias("lat"), F.avg("lon").alias("lon"), F.avg("elev").alias("elev")))
# Also grab each station's climate letter (same 2017 map the splits used).
meta = spark.read.parquet(f"{base}/station_metadata")
clim = (meta.filter((F.col("quantity") == "climate classification") &
                    (F.col("source_name") == "koeppen_geiger_2017"))
            .select("network", "station", F.substring("value", 1, 1).alias("climate"))
            .dropDuplicates(["network", "station"]))
rows = locs.join(clim, ["network", "station"], "left").collect()
spark.stop()

# 2. Look up each station's split (train / val / test) from issue #8's file.
splits = json.load(open("splits/stations.json"))
split_of = {sid: name for name in ("train", "val", "test") for sid in splits[name]}

# 3. Write the small table.
os.makedirs("figures/eda", exist_ok=True)
counts = Counter()
with open("figures/eda/stations.csv", "w", newline="") as f:
    out = csv.writer(f)
    out.writerow(["station_id", "network", "station", "lat", "lon", "elev_m", "climate", "split"])
    for r in sorted(rows, key=lambda r: (r.network, r.station)):
        sid = f"{r.network}:{r.station}"
        split = split_of.get(sid, "unassigned")
        counts[split] += 1
        out.writerow([sid, r.network, r.station, round(r.lat, 4), round(r.lon, 4), round(r.elev), r.climate or "?", split])

# 4. Quick check printed to the screen.
print("stations written:", sum(counts.values()))
for name in ("train", "val", "test", "unassigned"):
    print(f"  {name:<10} {counts[name]}")
