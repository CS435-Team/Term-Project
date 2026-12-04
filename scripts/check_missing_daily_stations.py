from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("Check missing daily stations")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    home = Path.home()
    raw = spark.read.parquet(
        (home / "cs435-project-ingest/20261202T090854002242Z/measurements").as_uri()
    )
    output = (home / "cs435-project-daily/20261203T052421429539Z").as_uri()
    daily = spark.read.parquet(output + "/daily_by_sensor")
    hourly = spark.read.parquet(output + "/clean_hourly")

    original = raw.select("network", "station").distinct()
    retained = daily.filter("variable = 'soil_moisture'").select(
        "network", "station"
    ).distinct()
    missing = original.join(retained, ["network", "station"], "left_anti")

    print("Stations without qualifying daily soil moisture:")
    missing.show(truncate=False)

    target = raw.filter(
        F.col("variable").isin("soil_moisture", "soil_temperature")
        & (F.abs(F.col("depth_from") - 0.05) <= 0.001)
        & (F.abs(F.col("depth_to") - 0.05) <= 0.001)
    ).join(missing, ["network", "station"])

    print("Target-layer raw readings and flags:")
    target.groupBy("network", "station", "variable", "ismn_flag").count().show(
        100, truncate=False
    )

    print("Surviving moisture hours by sensor:")
    hourly.filter("variable = 'soil_moisture'").join(
        missing, ["network", "station"]
    ).withColumn("date", F.to_date("hour")).groupBy(
        "network", "station", "sensor", "depth_from", "depth_to", "date"
    ).agg(F.countDistinct("hour").alias("hours")).groupBy(
        "network", "station", "sensor", "depth_from", "depth_to"
    ).agg(
        F.count("*").alias("days_with_any_valid_hours"),
        F.max("hours").alias("best_daily_hours")
    ).show(100, truncate=False)
finally:
    spark.stop()
