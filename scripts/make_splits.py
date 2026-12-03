import sys
import json, os, random
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("splits").getOrCreate()

SEED = 435
base = sys.argv[1] if len(sys.argv) > 1 else "colorado-parquet"
locs = spark.read.parquet(f"{base}/station_locations")
meta = spark.read.parquet(f"{base}/station_metadata")

# 1. each station's climate letter (2017 map)
clim = (meta.filter((F.col("quantity") == "climate classification") &
                    (F.col("source_name") == "koeppen_geiger_2017"))
            .select("network", "station", F.substring("value", 1, 1).alias("climate")))
rows = locs.select("network", "station").join(clim, ["network", "station"], "left").collect()

# 2. group stations by network + climate letter
groups = {}
for r in rows:
    groups.setdefault((r.network, r.climate or "?"), []).append(f"{r.network}:{r.station}")

# 3. pool tiny groups so every network reaches val/test
merged = {}
for (net, c), ids in groups.items():
    key = (net, c) if len(ids) >= 7 else (net, "mixed")
    merged.setdefault(key, []).extend(ids)
groups = merged

# 4. shuffle each group with a fixed seed, deal out 70/15/15
rng = random.Random(SEED)
split = {"train": [], "val": [], "test": []}
for key in sorted(groups):
    ids = sorted(groups[key]); rng.shuffle(ids)
    n = len(ids); n_test = round(n * 0.15); n_val = round(n * 0.15)
    split["test"] += ids[:n_test]
    split["val"] += ids[n_test:n_test + n_val]
    split["train"] += ids[n_test + n_val:]
    print(key, n, "->", n - n_test - n_val, n_val, n_test)

# 5. save the lists
os.makedirs("splits", exist_ok=True)
with open("splits/stations.json", "w") as f:
    json.dump({"seed": SEED, "climate_source": "koeppen_geiger_2017", **split}, f, indent=2)
print({k: len(v) for k, v in split.items()})

# 6. tag every row with a station group and a time group
m = spark.read.parquet(f"{base}/measurements")
m = m.withColumn("sid", F.concat_ws(":", "network", "station"))

station_group = (F.when(F.col("sid").isin(split["test"]), "test")
                  .when(F.col("sid").isin(split["val"]), "val")
                  .otherwise("train"))
time_group = (F.when(F.col("ts_utc") >= "2026-01-01", "test")
               .when(F.col("ts_utc") >= "2025-12-25", "gap")
               .otherwise("train"))
m = m.withColumn("station_group", station_group).withColumn("time_group", time_group)

# 7. counts for the report
(m.filter(F.col("variable") == "soil_moisture")
  .groupBy("station_group", "time_group")
  .agg(F.count("*").alias("rows"), F.countDistinct("sid").alias("stations"))
  .orderBy("station_group", "time_group")
  .show())
