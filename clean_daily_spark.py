"""Task #5 development: raw task #4 Parquet -> cleaned hourly and daily tables.

Default output remains per sensor for reproducibility.
--sensor-policy concatenate implements the issue #3 replacement-sensor decision
and writes station-level daily and wide tables. Overlapping sensor hours fail.
The legacy mean mode is retained for comparison, not the approved policy.
Temperature and physical-bound policies confirmed by Amber on 2026-12-03.
"""
import argparse
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from urllib.parse import urlparse


VARIABLES = {
    'soil_moisture': 'sm', 'soil_temperature': 'ts', 'air_temperature': 'ta',
    'precipitation': 'p', 'snow_depth': 'sd', 'snow_water_equivalent': 'sweq',
}
KEYS = ['network', 'station', 'variable', 'depth_from', 'depth_to', 'sensor']


def as_uri(path):
    return path if urlparse(path).scheme else Path(path).resolve().as_uri()


def clean_tables(raw, moisture_max=0.6, temp_min=-60.0, temp_max=60.0,
                 min_hours=20, sensor_policy='separate'):
    """Return lazy tables. No UDFs, filling, lags, targets or splits.

    Temperature evidence is collapsed at exact station/depth/hour using the
    minimum physically plausible temperature. Any below-zero probe excludes
    that hour; a thawed hour also needs at least one G temperature reading.
    Missing/unusable temperature is excluded for soil variables, counted
    separately. Weather predictors are not masked by soil temperature.
    """
    from pyspark.sql import functions as F

    if sensor_policy not in ('separate', 'mean', 'concatenate'):
        raise ValueError(f'Unknown sensor policy: {sensor_policy}')

    soil = F.col('variable').isin('soil_moisture', 'soil_temperature')
    target = ((F.abs(F.col('depth_from') - 0.05) <= 0.001)
              & (F.abs(F.col('depth_to') - 0.05) <= 0.001))
    scoped = raw.filter(F.col('variable').isin(*VARIABLES)).filter(~soil | target)
    scoped = scoped.withColumn('hour', F.date_trunc('hour', 'ts_utc'))
    if sensor_policy == 'concatenate':
        # Check raw scoped observations so flags cannot hide sensor overlaps.
        # Normalize target depths for the eventual station-level feature table.
        candidates = scoped.withColumn('depth_from', F.when(
            soil, F.lit(0.05)).otherwise(F.col('depth_from'))).withColumn(
            'depth_to', F.when(soil, F.lit(0.05)).otherwise(F.col('depth_to')))
        overlaps = candidates.select(*KEYS, 'hour').distinct().groupBy(
            *KEYS[:-1], 'hour'
        ).count().filter(F.col('count') > 1)
        if overlaps.limit(1).count():
            raise ValueError(
                'Overlapping sensors at station/variable/depth/hour; '
                'concatenation requires non-overlapping histories')

    # Preserve raw sensor series; refuse non-hourly timestamps rather than count
    # several sub-hourly readings as separate valid hours.
    good_flag = F.coalesce(F.col('ismn_flag') == 'G', F.lit(False))
    finite = (F.col('value').isNotNull() & ~F.isnan('value')
              & (F.abs(F.col('value')) < F.lit(float('inf'))))
    physical = finite & F.when(
        F.col('variable') == 'soil_moisture', F.col('value').between(0.0, moisture_max)
    ).when(
        F.col('variable').isin('soil_temperature', 'air_temperature'),
        F.col('value').between(temp_min, temp_max)
    ).otherwise(F.col('value') >= 0.0)
    good = scoped.filter(good_flag)
    ranged = good.filter(physical)

    temperature_keys = ['network', 'station', 'depth_from', 'depth_to', 'hour']
    temperatures = scoped.filter(
        (F.col('variable') == 'soil_temperature') & physical
    ).groupBy(*temperature_keys).agg(
        F.min('value').alias('temperature_min'),
        F.max(F.when(good_flag, 1).otherwise(0)).alias('temperature_has_good')
    )
    joined = ranged.join(temperatures, temperature_keys, 'left')
    frozen = soil & F.coalesce(F.col('temperature_min') < 0.0, F.lit(False))
    unknown = soil & (F.col('temperature_min').isNull()
                      | (F.col('temperature_has_good') != 1))
    unfrozen = joined.filter(~soil | (
        (F.col('temperature_min') >= 0.0) & (F.col('temperature_has_good') == 1)
    ))
    sensor_hour_keys = KEYS + ['hour']
    # Duplicated source records with the same numeric value are harmless; a
    # contradictory same-sensor/hour value is a data issue, not an average.
    conflicts = unfrozen.groupBy(*sensor_hour_keys).agg(
        F.countDistinct('value').alias('distinct_values')
    ).filter(F.col('distinct_values') > 1)
    sensor_hours = unfrozen.groupBy(*sensor_hour_keys).agg(
        F.min('value').alias('value'), F.count('*').alias('source_records')
    )
    if sensor_policy in ('mean', 'concatenate'):
        # Normalize equivalent target layers only AFTER matching temperatures.
        hours = sensor_hours.withColumn('depth_from', F.when(
            soil, F.lit(0.05)).otherwise(F.col('depth_from'))).withColumn(
            'depth_to', F.when(soil, F.lit(0.05)).otherwise(F.col('depth_to')))
        hours = hours.groupBy(*KEYS[:-1], 'hour').agg(
            (F.avg('value') if sensor_policy == 'mean'
             else F.min('value')).alias('value'),
            F.sum('source_records').alias('source_records'),
            F.count('*').alias('sensor_count')
        ).withColumn('sensor', F.lit(
            'hourly_sensor_mean' if sensor_policy == 'mean'
            else 'concatenated_history'))
    else:
        hours = sensor_hours.withColumn('sensor_count', F.lit(1))
    daily_all = hours.withColumn('date', F.to_date('hour')).groupBy(
        *KEYS, 'date'
    ).agg(
        F.avg('value').alias('mean'), F.min('value').alias('min'),
        F.max('value').alias('max'), F.sum('value').alias('total'),
        F.countDistinct('hour').alias('valid_hours'),
        F.max('sensor_count').alias('max_sensors_per_hour')
    ).withColumn('coverage', F.col('valid_hours') / F.lit(24.0))
    daily = daily_all.filter(F.col('valid_hours') >= min_hours).withColumn(
        'year', F.year('date'))
    # A precipitation mean is not a daily rainfall total; expose only the sum.
    daily = daily.withColumn('mean', F.when(F.col('variable') != 'precipitation', F.col('mean')))
    wide = None
    if sensor_policy in ('mean', 'concatenate'):
        expressions = []
        for variable, code in VARIABLES.items():
            for stat in (['total'] if code == 'p' else ['mean', 'min', 'max']):
                name = f'{code}_{"sum" if stat == "total" else stat}'
                expressions.append(F.max(F.when(
                    F.col('variable') == variable, F.col(stat))).alias(name))
            expressions.append(F.max(F.when(
                F.col('variable') == variable, F.col('valid_hours'))).alias(f'{code}_n'))
        wide = daily.groupBy('network', 'station', 'date', 'year').agg(*expressions)
    return dict(scoped=scoped, good=good, physical=ranged, joined=joined,
                frozen=joined.filter(frozen), unknown=joined.filter(~frozen & unknown),
                unfrozen=unfrozen, conflicts=conflicts, hours=hours,
                daily_all=daily_all, daily=daily, wide=wide)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', required=True, help='Task #4 measurements/ directory')
    parser.add_argument('--output', help='NEW output directory; timestamped by default')
    parser.add_argument('--sensor-policy', choices=['separate', 'mean', 'concatenate'], default='separate')
    parser.add_argument('--moisture-max', type=float, default=0.6)
    parser.add_argument('--temperature-min', type=float, default=-60.0)
    parser.add_argument('--temperature-max', type=float, default=60.0)
    parser.add_argument('--min-hours', type=int, default=20)
    args = parser.parse_args()
    if not 20 <= args.min_hours <= 24:
        parser.error('min-hours must be between 20 and 24')
    if not (math.isfinite(args.moisture_max) and 0 < args.moisture_max <= 1):
        parser.error('moisture-max must be finite and in (0, 1]')
    if not (math.isfinite(args.temperature_min) and math.isfinite(args.temperature_max)
            and args.temperature_min < 0 < args.temperature_max):
        parser.error('Temperature limits must be finite and bracket zero')
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession, functions as F
    run = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    output = as_uri(args.output or str(Path.home()/'cs435-project-daily'/run)).rstrip('/')
    source = as_uri(args.input)
    spark = SparkSession.builder.appName('CS435-issue5-clean-daily').config(
        'spark.sql.session.timeZone', 'UTC').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    started = perf_counter()
    try:
        path = spark._jvm.org.apache.hadoop.fs.Path(output)
        fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        if fs.exists(path):
            raise FileExistsError(output)
        raw = spark.read.parquet(source)
        tables = clean_tables(raw, args.moisture_max, args.temperature_min,
                              args.temperature_max, args.min_hours, args.sensor_policy)
        scoped = tables['scoped']
        if scoped.filter(F.col('ts_utc').isNull() | (F.col('ts_utc') != F.col('hour'))).limit(1).count():
            raise ValueError('Expected non-null hourly timestamps on exact hour boundaries')
        # Weather depths should each define one station variable series, apart
        # from sensor redundancy. Do not silently pivot away multiple heights.
        weather_depths = scoped.filter(~F.col('variable').isin(
            'soil_moisture', 'soil_temperature')).select(
                'network', 'station', 'variable', 'depth_from', 'depth_to').distinct()
        if weather_depths.groupBy('network', 'station', 'variable').count().filter(
                F.col('count') > 1).limit(1).count():
            raise ValueError('Multiple weather heights/depths require an explicit selection')
        tables['unfrozen'].persist(StorageLevel.DISK_ONLY)
        if tables['conflicts'].limit(1).count():
            raise ValueError('Conflicting readings for the same sensor/hour; inspect before aggregation')
        funnel = []
        for name in ['scoped', 'good', 'physical', 'frozen', 'unknown', 'unfrozen',
                     'hours', 'daily_all', 'daily']:
            counts = {r['variable']: r['count'] for r in tables[name].groupBy('variable').count().collect()}
            funnel.append(dict(stage=name, unit='daily_rows' if name.startswith('daily') else 'hourly_rows',
                               total=sum(counts.values()), by_variable=counts))
            print(name, sum(counts.values()), counts, flush=True)
        if not funnel[0]['total']:
            raise ValueError('No scoped input records')
        tables['hours'].write.mode('errorifexists').partitionBy('network', 'variable').parquet(output+'/clean_hourly')
        daily_folder = ('daily_by_sensor' if args.sensor_policy == 'separate'
                        else 'daily_by_station')
        tables['daily'].write.mode('errorifexists').partitionBy('year').parquet(
            output+'/'+daily_folder)
        if tables['wide'] is not None:
            tables['wide'].write.mode('errorifexists').partitionBy('year').parquet(output+'/daily_wide')
        summary = dict(input=source, output=output, settings=vars(args), funnel=funnel,
                       provisional=(args.sensor_policy != 'concatenate'), timezone='UTC',
                       policy_confirmation='Audit PR #27; Amber Teams confirmation 2026-12-03', nominal_soil_layer_m=0.05,
                       soil_depth_tolerance_m=0.001,
                       temperature_policy='Same exact depth/hour: any plausible frozen probe excludes; at least one G probe required to establish thawed',
                       missing_temperature='Exclude soil readings; retain weather predictors',
                       physical_ranges='SM [0,moisture_max]; soil/air temp configured limits; precipitation/snow/SWE finite and nonnegative',
                       spark_version=spark.version, master=spark.sparkContext.master,
                       wall_clock_seconds=round(perf_counter()-started, 3))
        spark.createDataFrame([(json.dumps(summary, indent=2),)], 'value string').coalesce(1).write.text(output+'/run_summary')
        print('SUMMARY\n'+json.dumps(summary, indent=2))
        tables['unfrozen'].unpersist(blocking=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
