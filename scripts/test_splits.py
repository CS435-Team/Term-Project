import json
from pyspark.sql import SparkSession, functions as F
from splits import add_split_labels, check_no_leak

spark = SparkSession.builder.appName("test_splits").getOrCreate()
s = json.load(open("splits/stations.json"))
tr, va, te = s["train"][0], s["val"][0], s["test"][0]

# fake rows: (network, station, target_date, expected station_group, expected time_group)
cases = [
    (*tr.split(":", 1), "2025-06-01", "train", "train"),
    (*va.split(":", 1), "2025-12-24", "val",   "train"),
    (*te.split(":", 1), "2025-12-28", "test",  "gap"),
    (*tr.split(":", 1), "2026-01-06", "train", "test"),  # Dec 30 input -> Jan 6 target
]
df = spark.createDataFrame(cases, "network string, station string, target_date string, exp_sg string, exp_tg string")
out = add_split_labels(df, "target_date")
out.show(truncate=False)

wrong = out.filter("station_group != exp_sg OR time_group != exp_tg").count()
assert wrong == 0, f"{wrong} rows labeled wrong"

check_no_leak(out, "target_date")   # should pass

# break it on purpose: pretend every row is training
try:
    check_no_leak(out.withColumn("time_group", F.lit("train")), "target_date")
    print("FAIL: leak check missed a leak")
except AssertionError as e:
    print("leak check caught it:", e)

print("ALL TESTS PASSED")
