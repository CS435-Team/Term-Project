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
finally:
    spark.stop()
