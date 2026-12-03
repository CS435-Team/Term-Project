from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("peek").getOrCreate()

base = "colorado-parquet"
locs = spark.read.parquet(f"{base}/station_locations")
meta = spark.read.parquet(f"{base}/station_metadata")

locs.printSchema()
meta.printSchema()
print("stations:", locs.select("network", "station").distinct().count())
meta.groupBy("network").count().show()
locs.groupBy("network").count().show()
meta.select("quantity").distinct().show(50, truncate=False)
meta.filter(meta.quantity.contains("climate")).select("network","station","value").show(10, truncate=False)
meta.filter(meta.quantity=="climate classification").groupBy("source_name").count().show(truncate=False)
