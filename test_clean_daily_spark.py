"""Small task #5 correctness fixture; run with spark-submit before real data."""
from datetime import datetime, timedelta, timezone
from pyspark.sql import SparkSession, functions as F
from clean_daily_spark import clean_tables


spark = SparkSession.builder.appName('issue5-correctness-fixture').config(
    'spark.sql.session.timeZone', 'UTC').config('spark.sql.shuffle.partitions', '2').getOrCreate()
spark.sparkContext.setLogLevel('WARN')
rows = []
day = datetime(2020, 1, 1, tzinfo=timezone.utc)


def add(station, variable, hour, value, flag='G', sensor='a', depth=0.0508):
    rows.append(('SNOTEL', station, variable, depth, depth, sensor,
                 day+timedelta(hours=hour), value, flag))


for hour in range(24):
    for station in ['enough', 'short', 'missing', 'frozen', 'bad', 'conflict']:
        add(station, 'soil_moisture', hour, 0.2)
        if station != 'missing':
            add(station, 'soil_temperature', hour,
                -1.0 if station == 'frozen' else 5.0)
    add('rain', 'precipitation', hour, 1.0, depth=0.0)
    add('enough', 'soil_moisture', hour, 0.4, sensor='b')
    add('other-depth', 'soil_moisture', hour, 0.3, depth=0.2)
# Below-coverage and exactly-at-coverage cases, a physical violation, and a
# contradictory sensor/hour. A duplicated raw record must not add coverage.
rows = [r for r in rows if not (
    (r[1] == 'short' and r[2] == 'soil_moisture' and r[6].hour >= 19)
    or (r[1] == 'enough' and r[2] == 'soil_moisture' and r[6].hour >= 20))]
add('enough', 'soil_moisture', 0, 0.2)
add('bad', 'soil_moisture', 0, 0.9, sensor='bad-probe')
add('conflict', 'soil_moisture', 0, 0.3)
schema = ('network string, station string, variable string, depth_from double, '
          'depth_to double, sensor string, ts_utc timestamp, value double, ismn_flag string')
try:
    raw = spark.createDataFrame(rows, schema)
    tables = clean_tables(raw)
    assert tables['conflicts'].filter("station = 'conflict'").count() == 1
    assert tables['unknown'].filter("station = 'missing'").count() == 24
    assert tables['frozen'].filter("station = 'frozen'").count() == 48
    assert tables['unfrozen'].filter("station in ('missing','frozen')").count() == 0
    assert tables['physical'].filter("sensor = 'bad-probe'").count() == 0
    assert tables['scoped'].filter("station = 'other-depth'").count() == 0
    assert tables['daily'].filter("station = 'short' AND variable = 'soil_moisture'").count() == 0
    enough = tables['daily'].filter("station = 'enough' AND variable = 'soil_moisture'").collect()
    assert len(enough) == 2 and all(r.valid_hours == 20 for r in enough)
    rain = tables['daily'].filter("station = 'rain'").first()
    assert rain.total == 24.0 and rain.mean is None
    print('PASS: coverage, duplicate records, conflicts, frozen/missing temperature, depth, physical range, precipitation')
    averaged = clean_tables(raw.filter("station != 'conflict'"), sensor_policy='mean')
    result = averaged['wide'].filter("station = 'enough'").first()
    assert abs(result.sm_mean-0.3) < 1e-10 and result.sm_n == 20
    print('PASS: explicit hourly sensor averaging and wide feature columns')

    # Replacement histories must combine BEFORE applying daily coverage.
    rows.clear()
    for hour in range(24):
        for station, limit in [('replacement', 20), ('replacement-short', 19)]:
            if hour < limit:
                sensor = 'old' if hour < 8 else 'new'
                add(station, 'soil_moisture', hour,
                    0.2 if hour < 8 else 0.4, sensor=sensor)
                add(station, 'soil_temperature', hour, 5.0)
        add('replacement-rain', 'precipitation', hour,
            1.0 if hour < 8 else 2.0,
            sensor='old' if hour < 8 else 'new', depth=0.0)
    # Exact duplicates must neither inflate coverage nor rainfall totals.
    add('replacement', 'soil_moisture', 0, 0.2, sensor='old')
    add('replacement-rain', 'precipitation', 0, 1.0,
        sensor='old', depth=0.0)
    replacement_raw = spark.createDataFrame(rows, schema)
    separate = clean_tables(replacement_raw)
    assert separate['daily'].filter(
        "station = 'replacement' AND variable = 'soil_moisture'"
    ).count() == 0

    combined = clean_tables(replacement_raw, sensor_policy='concatenate')
    moisture = combined['daily'].filter(
        "station = 'replacement' AND variable = 'soil_moisture'"
    ).collect()
    assert len(moisture) == 1
    record = moisture[0]
    assert record.valid_hours == 20
    assert abs(record['mean'] - 0.32) < 1e-10
    assert record['min'] == 0.2 and record['max'] == 0.4
    assert record.max_sensors_per_hour == 1
    assert combined['daily'].filter(
        "station = 'replacement-short'"
    ).count() == 0
    wide = combined['wide'].filter("station = 'replacement'").collect()
    assert len(wide) == 1 and wide[0].sm_n == 20
    assert abs(wide[0].sm_mean - 0.32) < 1e-10
    rain = combined['wide'].filter(
        "station = 'replacement-rain'"
    ).first()
    assert rain.p_sum == 40.0 and rain.p_n == 24
    print('PASS: replacement-day coverage, weighted daily mean, wide rows, precipitation')

    for flag in ['G', 'D03']:
        rows.clear()
        add('replacement', 'soil_moisture', 0, 0.2,
            flag=flag, sensor='overlapping')
        overlap_raw = replacement_raw.union(spark.createDataFrame(rows, schema))
        try:
            clean_tables(overlap_raw, sensor_policy='concatenate')
        except ValueError as error:
            assert 'Overlapping sensors' in str(error), str(error)
        else:
            raise AssertionError(f'Overlap was not rejected for flag {flag}')
    print('PASS: overlapping sensors rejected regardless of flag')

    # Confirmed temperature policy: non-G frozen evidence still excludes.
    rows.clear()
    for hour in range(24):
        for station in ['nong-frozen', 'nong-thawed', 'zero-temp', 'implausible']:
            add(station, 'soil_moisture', hour, 0.2)
        add('nong-frozen', 'soil_temperature', hour, 5.0)
        add('nong-frozen', 'soil_temperature', hour, -1.0,
            flag='D03', sensor='extra')
        add('nong-thawed', 'soil_temperature', hour, 5.0, flag='D03')
        add('zero-temp', 'soil_temperature', hour, 0.0)
        add('implausible', 'soil_temperature', hour, 5.0)
        add('implausible', 'soil_temperature', hour, -61.0,
            flag='D03', sensor='extra')

    # Separate mode isolates temperature behavior; concatenate mode already
    # rejects overlapping sensors before reaching the temperature filter.
    temperature_tables = clean_tables(spark.createDataFrame(rows, schema))
    sm_daily = temperature_tables['daily'].filter(
        "variable = 'soil_moisture'")
    kept = {r.station: r.valid_hours for r in sm_daily.collect()}
    assert kept == {'zero-temp': 24, 'implausible': 24}, kept
    assert temperature_tables['frozen'].filter(
        "station = 'nong-frozen' AND variable = 'soil_moisture'"
    ).count() == 24
    assert temperature_tables['unknown'].filter(
        "station = 'nong-thawed' AND variable = 'soil_moisture'"
    ).count() == 24
    print('PASS: non-G frozen evidence, required G evidence, zero boundary, implausible temperature')
finally:
    spark.stop()
