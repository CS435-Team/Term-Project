"""Step 1: hourly measurements -> one row per station and day -> one feature table per horizon.

Needs to exist already:
    INGEST/measurements/         hourly readings (parse_raw_spark.py)
    INGEST/station_locations/    latitude, longitude, elevation
    INGEST/station_metadata/     soil texture, climate class, land cover
    splits/stations.json         which stations are train / val / test

    spark-submit pipeline/jobs/preprocess.py INGEST DATA RESULTS [--horizons 1 3 7]
                 [--start-date 2016-12-01] [--end-date 2026-11-30]

Writes:
    DATA/daily_wide/             one row per station and day
    DATA/features_h<H>/          what baseline.py and random_forest.py read
    RESULTS/preprocess_run.json  row counts and seconds per step

Shares only the ingest and the split file with the team pipeline (run.sh); everything
else is built here, under DATA. mvp.sh fills in the paths.

Same rules as the team's clean_daily_spark.py (--sensor-policy concatenate) and
jobs/build_features.py, without their funnel counts and quality reports.
"""
import argparse
import os
import json
import math

from pyspark.sql import Window, functions as F

from common import CODE_FOLDER, RunLog, start_spark, stop_if_missing, stop_if_present

STATION = ["network", "station"]
SPLIT_FILE = CODE_FOLDER / "splits" / "stations.json"

# Cleaning rules
SHORT_NAME = {"soil_moisture": "sm", "soil_temperature": "ts", "air_temperature": "ta",
              "precipitation": "p", "snow_depth": "sd", "snow_water_equivalent": "sweq"}
SOIL_VARIABLES = ("soil_moisture", "soil_temperature")
MOISTURE_MAX = float(os.environ.get("MOISTURE_MAX", "0.6"))
TEMPERATURE_MIN = float(os.environ.get("TEMPERATURE_MIN", "-60"))
TEMPERATURE_MAX = float(os.environ.get("TEMPERATURE_MAX", "60"))
HOURS_NEEDED_PER_DAY = int(os.environ.get("MIN_HOURS", "20"))
ONE_SERIES = STATION + ["variable", "layer_from", "layer_to"]

# Feature rules
TARGET = "sm_mean"
LAGS = (1, 3, 7)
LAGGED_COLUMNS = {"sm_mean": LAGS, "ts_mean": LAGS, "ta_mean": LAGS, "sd_mean": (1,), "sweq_mean": (1,)}
FILL_REACH = {3: int(os.environ.get("FILL_REACH_DAYS", "3")), 7: int(os.environ.get("FILL_REACH_DAYS", "3"))}           # a filled moisture lag may look this many extra days back
RAIN = "p_sum"
RAIN_TOTAL_DAYS = (1, 3, 7)
SNOW_LAGS = ("sd_mean_lag1", "sweq_mean_lag1")
SEASONS = {"DJF": (12, 1, 2), "MAM": (3, 4, 5), "JJA": (6, 7, 8), "SON": (9, 10, 11)}
SOIL_TEXTURE_LAYER = (0.0, 0.3)     # metres
CLIMATE_SOURCE = "koeppen_geiger_2017"
LAND_COVER_SOURCE = "CCI_landcover_2010"
STATION_ATTRIBUTES = ["latitude", "longitude", "elevation", "climate_kg", "landcover",
                      "clay_fraction", "sand_fraction", "silt_fraction"]
GAP_START, TEST_START = "2025-12-25", "2026-01-01"


# ------------------------------------------------------------ hourly -> daily

def keep_needed_readings(hourly):
    """The six variables we use; soil ones only at 5 cm."""
    is_soil = F.col("variable").isin(*SOIL_VARIABLES)
    at_5cm = ((F.abs(F.col("depth_from") - 0.05) <= 0.001)
              & (F.abs(F.col("depth_to") - 0.05) <= 0.001))
    return (hourly
            .filter(F.col("variable").isin(*SHORT_NAME))
            .filter(~is_soil | at_5cm)
            .withColumn("hour", F.date_trunc("hour", "ts_utc"))
            # Probes within 1 mm of 5 cm count as one layer. The exact depths stay as well:
            # the frozen-soil check matches on them.
            .withColumn("layer_from", F.when(is_soil, F.lit(0.05)).otherwise(F.col("depth_from")))
            .withColumn("layer_to", F.when(is_soil, F.lit(0.05)).otherwise(F.col("depth_to"))))


def count_input_problems(readings):
    """One row of counts. Both problem counts must be zero for the data to be trusted."""
    off_the_hour = F.col("ts_utc").isNull() | (F.col("ts_utc") != F.col("hour"))
    per_hour = readings.groupBy(*ONE_SERIES, "hour").agg(
        F.countDistinct("sensor").alias("sensors"),
        F.max(off_the_hour.cast("int")).alias("off_the_hour"))
    return per_hour.agg(
        F.count("*").alias("station_hours"),
        F.sum((F.col("sensors") > 1).cast("int")).alias("hours_with_two_sensors"),
        F.sum("off_the_hour").alias("hours_off_the_hour"))


def keep_trustworthy_hours(readings):
    """Flagged good, physically possible, and (for soil) not frozen.
    One value per station, variable, layer and hour."""
    variable, value = F.col("variable"), F.col("value")
    is_soil = variable.isin(*SOIL_VARIABLES)
    flagged_good = F.coalesce(F.col("ismn_flag") == "G", F.lit(False))
    is_a_number = value.isNotNull() & ~F.isnan(value) & (F.abs(value) < float("inf"))
    is_possible = is_a_number & (
        F.when(variable == "soil_moisture", value.between(0.0, MOISTURE_MAX))
        .when(variable.isin("soil_temperature", "air_temperature"),
              value.between(TEMPERATURE_MIN, TEMPERATURE_MAX))
        .otherwise(value >= 0.0))

    # Frozen soil gives false moisture readings. Per station, exact depth and hour: the
    # coldest soil temperature must be at or above zero, and at least one of those
    # temperature readings must be flagged good.
    same_probe = STATION + ["depth_from", "depth_to", "hour"]
    soil_temperature = (readings
                        .filter((variable == "soil_temperature") & is_possible)
                        .groupBy(*same_probe)
                        .agg(F.min("value").alias("coldest"),
                             F.max(flagged_good.cast("int")).alias("has_good_reading")))
    not_frozen = (F.col("coldest") >= 0.0) & (F.col("has_good_reading") == 1)

    return (readings
            .filter(flagged_good & is_possible)
            .join(soil_temperature, same_probe, "left")
            .filter(~is_soil | not_frozen)
            .groupBy(*ONE_SERIES, "hour")
            # count_input_problems() rules out two sensors in one hour, so two different
            # values here mean one sensor contradicted itself.
            .agg(F.min("value").alias("value"),
                 (F.min("value") != F.max("value")).alias("conflict")))


def summarize_days(hours):
    """One row per station and day, one column per variable and statistic.
    Also two problem counts, `conflict` and `extra_layers`, checked in main() and dropped."""
    days = (hours
            .withColumn("date", F.to_date("hour"))
            .groupBy(*ONE_SERIES, "date")
            .agg(F.avg("value").alias("mean"),
                 F.min("value").alias("min"),
                 F.max("value").alias("max"),
                 F.sum("value").alias("total"),
                 F.count("*").alias("hours"),
                 F.max(F.col("conflict").cast("int")).alias("conflict"))
            .filter(F.col("hours") >= HOURS_NEEDED_PER_DAY))

    def value_of(variable, statistic):
        return F.max(F.when(F.col("variable") == variable, F.col(statistic)))

    columns = []
    for variable, short in SHORT_NAME.items():
        if variable == "precipitation":             # rain is a daily total, never a mean
            columns.append(value_of(variable, "total").alias("p_sum"))
        else:
            for statistic in ("mean", "min", "max"):
                columns.append(value_of(variable, statistic).alias(f"{short}_{statistic}"))
        columns.append(value_of(variable, "hours").alias(f"{short}_n"))

    # A station-day has one row per variable and layer. More rows than variables means a
    # weather variable was measured at two heights, which the step below would blend.
    extra_layers = F.count("*") - F.countDistinct("variable")
    return (days.groupBy(*STATION, "date")
            .agg(*columns,
                 F.max("conflict").alias("conflict"),
                 extra_layers.alias("extra_layers"))
            .withColumn("year", F.year("date")))


# ------------------------------------------------------------ daily -> features

def load_station_attributes(spark, ingest):
    """One row per station: where it is, its topsoil texture, climate class and land cover."""
    locations = (spark.read.parquet(f"{ingest}/station_locations")
                 .groupBy(*STATION)
                 .agg(F.min("lat").alias("latitude"),
                      F.min("lon").alias("longitude"),
                      F.min("elev").alias("elevation")))

    in_texture_layer = ((F.abs(F.col("depth_from") - SOIL_TEXTURE_LAYER[0]) < 1e-6)
                        & (F.abs(F.col("depth_to") - SOIL_TEXTURE_LAYER[1]) < 1e-6))

    def texture(quantity):
        matches = (F.col("quantity") == quantity) & in_texture_layer
        return F.max(F.when(matches, F.col("value").cast("double")))

    def category(quantity, source):
        matches = (F.col("quantity") == quantity) & (F.col("source_name") == source)
        return F.max(F.when(matches, F.col("value")))

    descriptions = (spark.read.parquet(f"{ingest}/station_metadata")
                    .groupBy(*STATION)
                    .agg(texture("clay fraction").alias("clay_fraction"),
                         texture("sand fraction").alias("sand_fraction"),
                         texture("silt fraction").alias("silt_fraction"),
                         category("climate classification", CLIMATE_SOURCE).alias("climate_kg"),
                         category("land cover classification", LAND_COVER_SOURCE).alias("landcover")))
    return locations.join(descriptions, STATION, "left").select(*STATION, *STATION_ATTRIBUTES)


def calendar_columns():
    """Month, season, and day of year as a point on a circle (so Dec 31 sits next to Jan 1)."""
    month = F.month("date")
    angle = F.lit(2.0 * math.pi) * F.dayofyear("date") / F.lit(365.25)
    season = F.lit(None).cast("string")
    for name, months in SEASONS.items():
        season = F.when(month.isin(*months), F.lit(name)).otherwise(season)
    return [month.alias("month"), F.sin(angle).alias("doy_sin"), F.cos(angle).alias("doy_cos"),
            season.alias("season")]


def lag_columns(horizon):
    """Each row is a day being predicted. The forecast is made `horizon` days earlier, so
    "lag k" is the value on day - (horizon - 1) - k.

    Windows count calendar days, not rows: a missing day gives an empty lag, where a
    row-based lag would quietly hand back an older day.
    All windows share one grouping and ordering, so Spark sorts the data once for all of them.
    """
    forecast_gap = horizon - 1
    day_number = F.datediff(F.col("date"), F.to_date(F.lit("1970-01-01")))

    def days_back(furthest, nearest):
        return (Window.partitionBy(*STATION).orderBy(day_number)
                .rangeBetween(-(forecast_gap + furthest), -(forecast_gap + nearest)))

    columns = []

    # Exact lags: the value on that one day, or nothing.
    for column, lags in LAGGED_COLUMNS.items():
        for k in lags:
            columns.append(F.max(column).over(days_back(k, k)).alias(f"{column}_lag{k}"))

    # Filled moisture lags: the newest value on the exact day or up to `reach` days before
    # it, plus how many days old it is (0 = exact).
    for k, reach in FILL_REACH.items():
        window = days_back(k + reach, k)
        day_found = F.max(F.when(F.col(TARGET).isNotNull(), day_number)).over(window)
        exact_day = day_number - (forecast_gap + k)
        columns.append(F.last(TARGET, ignorenulls=True).over(window).alias(f"{TARGET}_lag{k}_fill"))
        columns.append((exact_day - day_found).alias(f"{TARGET}_lag{k}_age"))

    # Rain totals over the k days up to the forecast; empty unless all k days were measured.
    for k in RAIN_TOTAL_DAYS:
        window = days_back(k, 1)
        every_day_measured = F.count(RAIN).over(window) == k
        columns.append(F.when(every_day_measured, F.sum(RAIN).over(window)).alias(f"{RAIN}_{k}d"))
    return columns


def all_present(column_names):
    result = F.lit(True)
    for name in column_names:
        result = result & F.col(name).isNotNull()
    return result


def zero_where_missing(table, flag, column_names):
    """Missing rain or snow becomes 0; the has_* flag tells the model it was missing."""
    for name in column_names:
        table = table.withColumn(name, F.when(F.col(flag) == 1, F.col(name)).otherwise(F.lit(0.0)))
    return table


def split_columns():
    """station_group: from the split file. time_group: from the PREDICTED day."""
    stations_in = json.loads(SPLIT_FILE.read_text())
    station_id = F.concat_ws(":", *STATION)
    station_group = F.lit("unassigned")
    for group in ("train", "val", "test"):          # a later group wins, as in scripts/splits.py
        station_group = F.when(station_id.isin(stations_in[group]), group).otherwise(station_group)
    time_group = (F.when(F.col("date") >= TEST_START, "test")
                  .when(F.col("date") >= GAP_START, "gap")
                  .otherwise("train"))
    return station_group.alias("station_group"), time_group.alias("time_group")


def build_features(daily, station_attributes, horizon):
    rain_totals = [f"{RAIN}_{k}d" for k in RAIN_TOTAL_DAYS]
    exact_moisture_lags = [f"{TARGET}_lag{k}" for k in LAGS]
    filled_moisture_lags = [f"{TARGET}_lag{k}_fill" for k in FILL_REACH]
    same_day_columns = [c for c in (*LAGGED_COLUMNS, RAIN) if c != TARGET]

    features = (daily
                .select(*STATION, "date", "year", *LAGGED_COLUMNS, RAIN)
                .select("*", *calendar_columns(), *lag_columns(horizon))
                .withColumn("strict_ok", all_present(exact_moisture_lags))
                .withColumn("fill_ok", all_present(filled_moisture_lags))
                # The 7-day total needs every day the shorter totals need.
                .withColumn("has_precip", F.col(rain_totals[-1]).isNotNull().cast("int"))
                .withColumn("has_snow", all_present(SNOW_LAGS).cast("int")))
    features = zero_where_missing(features, "has_precip", rain_totals)
    features = zero_where_missing(features, "has_snow", SNOW_LAGS)

    return (features
            .join(F.broadcast(station_attributes), STATION, "left")     # a few hundred rows
            .select("*", *split_columns())
            .filter(F.col(TARGET).isNotNull() & F.col(f"{TARGET}_lag1").isNotNull())
            .filter(F.col("time_group") != "gap")
            # From the predicted day itself, only the target may remain.
            .drop(*same_day_columns))


# ------------------------------------------------------------ main

def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("ingest")
    parser.add_argument("data")
    parser.add_argument("results")
    parser.add_argument("--horizons", type=int, nargs="+", default=[1, 3, 7], choices=(1, 3, 7))
    parser.add_argument("--start-date", help="first day to keep, YYYY-MM-DD (default: no limit)")
    parser.add_argument("--end-date", help="last day to keep, YYYY-MM-DD (default: no limit)")
    args = parser.parse_args()
    if not math.isfinite(MOISTURE_MAX) or not 0 < MOISTURE_MAX <= 1:
        parser.error("MOISTURE_MAX must be finite and in (0, 1]")
    if not (math.isfinite(TEMPERATURE_MIN) and math.isfinite(TEMPERATURE_MAX)
            and TEMPERATURE_MIN < 0 < TEMPERATURE_MAX):
        parser.error("Temperature limits must be finite and bracket zero")
    if not 20 <= HOURS_NEEDED_PER_DAY <= 24:
        parser.error("MIN_HOURS must be between 20 and 24")
    if any(v < 0 or v > 3 for v in FILL_REACH.values()):
        parser.error("FILL_REACH_DAYS must be between 0 and 3")
    ingest, data = args.ingest.rstrip("/"), args.data.rstrip("/")

    spark = start_spark("ismn-preprocess")
    feature_folders = [f"{data}/features_h{h}" for h in args.horizons]
    stop_if_missing(spark, [f"{ingest}/station_locations", f"{ingest}/station_metadata",
                            f"{ingest}/measurements"])
    stop_if_present(spark, feature_folders + [f"{data}/daily_wide"])
    log = RunLog(spark, dict(
        vars(args), moisture_max=MOISTURE_MAX,
        temperature_min=TEMPERATURE_MIN, temperature_max=TEMPERATURE_MAX,
        min_hours=HOURS_NEEDED_PER_DAY, fill_reach=FILL_REACH,
        split_file=str(SPLIT_FILE), gap_start=GAP_START, test_start=TEST_START,
    ))

    hourly = spark.read.parquet(f"{ingest}/measurements")
    # The same years for every region, whatever its hourly table holds. Times are UTC.
    if args.start_date:
        hourly = hourly.filter(F.col("ts_utc") >= F.to_timestamp(F.lit(args.start_date)))
    if args.end_date:
        hourly = hourly.filter(F.col("ts_utc") < F.to_timestamp(F.date_add(F.lit(args.end_date), 1)))
    readings = keep_needed_readings(hourly)
    problems = count_input_problems(readings).first().asDict()
    log.step("check hourly input", **problems)
    if (not problems["station_hours"] or problems["hours_with_two_sensors"]
            or problems["hours_off_the_hour"]):
        raise SystemExit(f"the hourly input has problems: {problems}")

    daily = summarize_days(keep_trustworthy_hours(readings)).cache()
    problems = daily.agg(
        F.count("*").alias("rows"),
        F.sum("conflict").alias("days_with_conflicts"),
        F.sum((F.col("extra_layers") > 0).cast("int")).alias("days_with_extra_layers"),
    ).first().asDict()
    log.step("build daily table", **problems)
    if problems["days_with_conflicts"] or problems["days_with_extra_layers"]:
        raise SystemExit(f"the daily table has problems: {problems}")

    daily.drop("conflict", "extra_layers").write.mode("errorifexists").parquet(f"{data}/daily_wide")
    log.step("write daily table")

    repeated_days = daily.groupBy(*STATION, "date").count().filter("count > 1").limit(1).count()
    if repeated_days:
        raise SystemExit("a station has two rows for one day; the lag windows need exactly one")

    # Every horizon reuses the cached daily table.
    station_attributes = load_station_attributes(spark, ingest)
    for horizon in args.horizons:
        features = build_features(daily, station_attributes, horizon).cache()
        rows_per_group = {row.station_group: row["count"]
                          for row in features.groupBy("station_group").count().collect()}
        if rows_per_group.get("unassigned"):
            raise SystemExit(f"{rows_per_group['unassigned']} rows are from stations missing in {SPLIT_FILE}")
        features.write.mode("errorifexists").parquet(f"{data}/features_h{horizon}")
        log.step(f"features h{horizon}", rows=sum(rows_per_group.values()), **rows_per_group)
        features.unpersist()

    spark.stop()
    log.save(f"{args.results}/preprocess_run.json")


if __name__ == "__main__":
    main()
