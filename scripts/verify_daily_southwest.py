from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("Verify Southwest daily output")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    root = (
        Path.home() / "cs435-project-daily/20261203T090609479382Z"
    ).as_uri()
    daily = spark.read.parquet(root + "/daily_by_sensor")

    daily.groupBy("variable").agg(
        F.count("*").alias("daily_rows"),
        F.min("valid_hours").alias("min_hours"),
        F.max("valid_hours").alias("max_hours")
    ).show(truncate=False)

    keys = [
        "network", "station", "variable", "depth_from",
        "depth_to", "sensor", "date"
    ]
    duplicates = daily.groupBy(*keys).count().filter("count > 1").count()
    invalid = daily.filter(
        (F.col("valid_hours") < 20)
        | (F.col("valid_hours") > 24)
        | F.col("date").isNull()
        | (F.col("date") < F.lit("2016-12-01").cast("date"))
        | (F.col("date") > F.lit("2026-11-30").cast("date"))
    ).count()

    moisture = daily.filter("variable = 'soil_moisture'")
    bad_moisture = moisture.filter(
        (F.col("min") < 0) | (F.col("max") > 0.6)
        | F.col("mean").isNull()
    ).count()

    print("Duplicate daily keys:", duplicates)
    print("Invalid coverage/dates:", invalid)
    print("Invalid moisture ranges:", bad_moisture)
    moisture.select("network", "station").distinct().groupBy(
        "network"
    ).count().show()

    assert duplicates == invalid == bad_moisture == 0
    print("PASS: saved daily keys, coverage, dates and moisture ranges")
finally:
    spark.stop()
