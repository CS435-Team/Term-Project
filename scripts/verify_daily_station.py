"""Verify concatenated daily output. Pass the output directory as argument."""
import sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("Verify station daily output")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def require_empty(frame, label):
    sample = frame.limit(5).collect()
    if sample:
        raise AssertionError(f"{label}: {sample}")
    print("PASS:", label, flush=True)


try:
    root = Path(sys.argv[1]).expanduser().resolve().as_uri()
    daily = spark.read.parquet(root + "/daily_by_station").cache()
    wide = spark.read.parquet(root + "/daily_wide").cache()
    keys = ["network", "station", "date"]
    codes = {
        "soil_moisture": "sm", "soil_temperature": "ts",
        "air_temperature": "ta", "precipitation": "p",
        "snow_depth": "sd", "snow_water_equivalent": "sweq",
    }
    assert daily.count() > 0 and wide.count() > 0, "Empty output"

    for frame, label in [(daily, "daily"), (wide, "wide")]:
        invalid = F.lit(False)
        for name in keys:
            invalid = invalid | F.col(name).isNull()
        invalid = (invalid
                   | ~F.col("date").between("2016-12-01", "2026-11-30")
                   | ~F.col("year").eqNullSafe(F.year("date")))
        require_empty(frame.filter(invalid), label + " keys and dates")

    require_empty(
        daily.groupBy(*keys, "variable").count().filter("count > 1"),
        "one daily row per station/date/variable")
    require_empty(
        wide.groupBy(*keys).count().filter("count > 1"),
        "one wide row per station/date")
    require_empty(
        daily.filter(
            F.col("variable").isNull()
            | ~F.col("variable").isin(*codes)
            | F.col("valid_hours").isNull()
            | ~F.col("valid_hours").between(20, 24)
            | ~F.col("coverage").eqNullSafe(F.col("valid_hours") / 24.0)
            | ~F.col("max_sensors_per_hour").eqNullSafe(F.lit(1))
            | ~F.col("sensor").eqNullSafe(F.lit("concatenated_history"))),
        "variables, coverage and sensor counts")

    soil = F.col("variable").isin("soil_moisture", "soil_temperature")
    require_empty(daily.filter(soil & (
        ~F.col("depth_from").eqNullSafe(F.lit(0.05))
        | ~F.col("depth_to").eqNullSafe(F.lit(0.05)))),
        "normalized soil depths")

    def finite(name):
        c = F.col(name)
        return c.isNotNull() & ~F.isnan(c) & (F.abs(c) < float("inf"))

    for variable, code in codes.items():
        part = daily.filter(F.col("variable") == variable)
        lower = -60.0 if variable == "air_temperature" else 0.0
        upper = (0.6 if variable == "soil_moisture" else
                 60.0 if variable in ("soil_temperature", "air_temperature")
                 else None)
        valid = (finite("min") & finite("max") & finite("total")
                 & (F.col("min") >= lower)
                 & (F.col("min") <= F.col("max")))
        if upper is not None:
            valid = valid & (F.col("max") <= upper)
        if variable == "precipitation":
            valid = valid & F.col("mean").isNull()
            stats = [("total", "p_sum")]
        else:
            valid = (valid & finite("mean")
                     & (F.col("mean") >= F.col("min") - 1e-10)
                     & (F.col("mean") <= F.col("max") + 1e-10))
            stats = [(s, f"{code}_{s}") for s in ("mean", "min", "max")]
        require_empty(part.filter(~valid), variable + " physical statistics")

        columns = [name for _, name in stats] + [f"{code}_n"]
        expected = part.select(
            *keys,
            *[F.col(source).alias(name) for source, name in stats],
            F.col("valid_hours").alias(f"{code}_n"))
        actual = wide.filter(F.col(f"{code}_n").isNotNull()).select(
            *keys, *columns)
        require_empty(expected.exceptAll(actual),
                      variable + " long rows represented in wide")
        require_empty(actual.exceptAll(expected),
                      variable + " wide values match long")
        require_empty(
            wide.filter(
                F.col(f"{code}_n").isNull()
                & F.greatest(*[
                    F.col(name).isNotNull().cast("int") for _, name in stats
                ], F.lit(0)).cast("boolean")),
            variable + " missing counts have missing values")

    expected_keys = daily.select(*keys).distinct()
    require_empty(expected_keys.exceptAll(wide.select(*keys)),
                  "no station-days missing from wide")
    require_empty(wide.select(*keys).exceptAll(expected_keys),
                  "no extra wide station-days")

    daily.groupBy("variable").count().show(truncate=False)
    moisture = daily.filter("variable = 'soil_moisture'")
    moisture.select("network", "station").distinct().groupBy("network").count().show()
    print("Daily station-variable rows:", daily.count())
    print("Wide station-days:", wide.count())
    print("Soil moisture station-days:", moisture.count())
    print("ALL STATION-DAILY CHECKS PASSED")
finally:
    spark.stop()
