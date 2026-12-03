from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("Check daily precipitation")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    root = (
        Path.home() / "cs435-project-daily/20261203T052421429539Z"
    ).as_uri()
    daily = spark.read.parquet(root + "/daily_by_sensor")
    hourly = spark.read.parquet(root + "/clean_hourly")

    sample = daily.filter(
        (F.col("variable") == "precipitation") & (F.col("total") > 0)
    ).first()
    assert sample is not None, "No rainy day found"

    match = hourly.filter(
        (F.col("network") == sample.network)
        & (F.col("station") == sample.station)
        & (F.col("variable") == "precipitation")
        & (F.col("sensor") == sample.sensor)
        & (F.col("depth_from") == sample.depth_from)
        & (F.col("depth_to") == sample.depth_to)
        & (F.to_date("hour") == F.lit(sample.date))
    ).agg(
        F.sum("value").alias("hourly_sum"),
        F.countDistinct("hour").alias("hours")
    ).first()

    print("Station/date:", sample.station, sample.date)
    print("Daily total:", sample.total)
    print("Independent hourly sum:", match.hourly_sum)
    print("Valid hours:", match.hours)
    assert abs(sample.total - match.hourly_sum) < 1e-8
    assert sample.valid_hours == match.hours
    print("PASS: daily precipitation equals sum of valid hourly values")
finally:
    spark.stop()
