from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("Verify Southwest ingestion")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    root = (
        Path.home() / "cs435-project-ingest/20261202T182604024040Z"
    ).as_uri()
    data = spark.read.parquet(root + "/measurements")

    data.agg(
        F.count("*").alias("rows"),
        F.min("ts_utc").alias("first_timestamp"),
        F.max("ts_utc").alias("last_timestamp"),
        F.sum(F.when(
            F.col("ts_utc").isNull()
            | (F.col("ts_utc") < F.lit("2016-12-01").cast("timestamp"))
            | (F.col("ts_utc") >= F.lit("2026-12-01").cast("timestamp")),
            1
        ).otherwise(0)).alias("invalid_or_outside_dates")
    ).show(truncate=False)

    stations = data.select("network", "station").distinct()
    stations.groupBy("network").count().show()

    metadata = spark.read.parquet(root + "/station_metadata")
    missing = stations.join(
        metadata.select("network", "station").distinct(),
        ["network", "station"], "left_anti"
    )
    print("Stations missing static metadata:", missing.count())
finally:
    spark.stop()
