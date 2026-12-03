"""Issue #3: quality and coverage audit of the ingested ISMN measurements.

Reads the Parquet written by parse_raw_spark.py (<input-root>/measurements) and
writes small CSV tables plus run_info.json into a NEW local folder on the driver.
Nothing is filtered or changed in the data; this only counts.

Tables (one per acceptance criterion of issue #3):
  flags_by_network.csv            1: % of readings by flag, every variable
  flags_target_by_network.csv     1: the same for the target (soil moisture near 5 cm)
  flags_target_by_month.csv       1: target flags by calendar month
  flag_combos_target.csv          1: exact flag strings, e.g. "D01,D03"
  station_coverage.csv            2: per station, target series: years, % hours, % days passing
  series_coverage.csv             2: the same for every variable and depth
  station_months.csv              2: per station and calendar month, target: days passing
  station_good_runs.csv           2: per station, target: unbroken stretches of passing days
  sensor_segments.csv             3: first/last reading of every sensor
  sensor_swaps.csv                3: target sensor changes with the mean before and after
  target_flags_vs_soil_temp.csv   4: target flag strings against in-situ soil temperature
  missing_by_variable.csv         5: missing-data rate per network and variable
  run_info.json                   the run's settings, counts, headline numbers and runtime

A reading can carry several flags ("D01,D03"), so flag percentages can sum past 100.
A day passes when it has at least ceil(min_coverage * 24) distinct hours (20 for 0.8).
"""
import argparse
import csv
import json
import math
import subprocess
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from urllib.parse import urlparse


TARGET_VARIABLE = 'soil_moisture'
SOIL_TEMPERATURE = 'soil_temperature'
TARGET_DEPTH_M = 0.0508          # SNOTEL 2 in; USCRN reports 0.05
DEPTH_TOLERANCE_M = 0.011
SWAP_WINDOW_DAYS = 30            # days compared on each side of a sensor change
KEY = ['network', 'station', 'variable', 'depth_from', 'depth_to']
# Timestamps are collected as UTC text. Collected timestamp objects would be
# converted to the driver machine's local time zone.
TS_FORMAT_SPARK, TS_FORMAT_PYTHON = 'yyyy-MM-dd HH:mm:ss', '%Y-%m-%d %H:%M:%S'


def pct(part, whole):
    return round(100.0 * part / whole, 3) if whole else None


def is_target(variable, depth_from):
    return variable == TARGET_VARIABLE and abs(depth_from - TARGET_DEPTH_M) < DEPTH_TOLERANCE_M


def write_csv(path, header, rows):
    with open(path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)
    return len(rows)


def git_commit():
    try:
        return subprocess.run(['git', 'rev-parse', 'HEAD'], capture_output=True, text=True,
                              cwd=Path(__file__).resolve().parent, timeout=10).stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        return None


def flag_shares(F, df, group):
    """Share of rows carrying each flag. One row per (group, flag)."""
    total = df.groupBy(*group).agg(F.count('*').alias('total_rows'))
    flag = F.trim(F.col('flag'))
    return (df.withColumn('flag', F.explode(F.split(F.coalesce(F.col('ismn_flag'), F.lit('')), ',')))
              .withColumn('flag', F.when(flag == '', F.lit('(none)')).otherwise(flag))
              .groupBy(*group, 'flag').agg(F.count('*').alias('rows'))
              .join(F.broadcast(total), group)
              .withColumn('pct', F.round(100 * F.col('rows') / F.col('total_rows'), 3))
              .orderBy(*group, F.desc('rows')))


def combo_shares(F, df, group):
    """Share of rows per exact flag string. One row per (group, ismn_flag)."""
    total = df.groupBy(*group).agg(F.count('*').alias('total_rows'))
    return (df.groupBy(*group, 'ismn_flag').agg(F.count('*').alias('rows'))
              .join(F.broadcast(total), group)
              .withColumn('pct', F.round(100 * F.col('rows') / F.col('total_rows'), 3))
              .orderBy(*group, F.desc('rows')))


def sensor_days(F, m):
    """One row per series, sensor and day. Hours are kept as a 24-bit set so that
    sub-hourly or repeated readings cannot count an hour twice."""
    hour_bit = 'shiftleft(1, hour(ts_utc))'
    good = F.col('is_good')
    return m.groupBy(*KEY, 'sensor', 'day').agg(
        F.expr(f'bit_or({hour_bit})').alias('hour_bits'),
        F.expr(f'bit_or(CASE WHEN is_good THEN {hour_bit} ELSE 0 END)').alias('good_bits'),
        F.count('*').alias('rows'),
        F.sum(good.cast('long')).alias('good_rows'),
        F.sum(F.col('value').isNull().cast('long')).alias('null_values'),
        F.sum(F.when(good, F.col('value'))).alias('good_sum'),
        F.count(F.when(good, F.col('value'))).alias('good_n'),
        F.min('ts_utc').alias('first_ts'), F.max('ts_utc').alias('last_ts'))


def series_days(F, per_sensor):
    """One row per series and day, sensors merged."""
    good_n = F.sum('good_n')
    return per_sensor.groupBy(*KEY, 'day').agg(
        F.expr('bit_count(bit_or(hour_bits))').alias('hours'),
        F.expr('bit_count(bit_or(good_bits))').alias('good_hours'),
        F.sum('rows').alias('rows'), F.sum('good_rows').alias('good_rows'),
        F.sum('null_values').alias('null_values'),
        F.when(good_n > 0, F.sum('good_sum') / good_n).alias('good_mean'))


def series_totals(F, daily, min_hours):
    """One row per series over the whole window."""
    return daily.groupBy(*KEY).agg(
        F.min('day').alias('first_day'), F.max('day').alias('last_day'),
        F.countDistinct(F.year('day')).alias('years_with_data'),
        F.count('*').alias('days_with_data'),
        F.sum('hours').alias('hours'), F.sum('good_hours').alias('good_hours'),
        F.sum('rows').alias('rows'), F.sum('good_rows').alias('good_rows'),
        F.sum('null_values').alias('null_values'),
        F.sum((F.col('hours') >= min_hours).cast('long')).alias('days_present_ok'),
        F.sum((F.col('good_hours') >= min_hours).cast('long')).alias('days_good_ok'))


def target_station_days(F, daily, min_hours):
    """One row per station and day for the target, with the two pass/fail marks.
    A station with two sensors inside the depth tolerance counts its better one."""
    near = F.abs(F.col('depth_from') - TARGET_DEPTH_M) < DEPTH_TOLERANCE_M
    return (daily.where((F.col('variable') == TARGET_VARIABLE) & near)
                 .groupBy('network', 'station', 'day')
                 .agg(F.max('hours').alias('hours'), F.max('good_hours').alias('good_hours'))
                 .withColumn('present_ok', F.col('hours') >= min_hours)
                 .withColumn('good_ok', F.col('good_hours') >= min_hours))


def station_months(F, days):
    """One row per station and calendar month ('2019-07') that has any reading."""
    return (days.groupBy('network', 'station', F.date_format('day', 'yyyy-MM').alias('month')).agg(
                F.count('*').alias('days_with_data'),
                F.sum(F.col('present_ok').cast('long')).alias('days_present_ok'),
                F.sum(F.col('good_ok').cast('long')).alias('days_good_ok'),
                F.sum('hours').alias('hours'), F.sum('good_hours').alias('good_hours'))
                .orderBy('network', 'station', 'month'))


def good_runs(F, Window, days):
    """Unbroken stretches of passing days. Inside one stretch the day minus its
    rank among the station's passing days is constant, so that difference names
    the stretch (the "gaps and islands" method)."""
    rank = F.row_number().over(Window.partitionBy('network', 'station').orderBy('day'))
    return (days.where(F.col('good_ok')).withColumn('rank', rank)
                .withColumn('run', F.expr('date_sub(day, rank)'))
                .groupBy('network', 'station', 'run').agg(
                    F.min('day').alias('first_day'), F.max('day').alias('last_day'),
                    F.count('*').alias('days'))
                .drop('run').orderBy('network', 'station', 'first_day'))


def days_of_month_in_window(month, start_day, end_day_exclusive):
    """Days of 'YYYY-MM' that fall inside the audit window."""
    year, mon = int(month[:4]), int(month[5:7])
    first, after = date(year, mon, 1), date(year + mon // 12, mon % 12 + 1, 1)
    return (min(after, end_day_exclusive) - max(first, start_day)).days


COVERAGE_HEADER = KEY + [
    'first_day', 'last_day', 'years_with_data', 'days_with_data', 'span_days',
    'hours', 'good_hours', 'pct_hours_present_span', 'pct_hours_present_window',
    'pct_good_hours_window', 'days_present_ok', 'days_good_ok',
    'pct_days_present_ok_span', 'pct_days_present_ok_window', 'pct_days_good_ok_window',
    'rows', 'good_rows', 'pct_rows_good', 'null_values', 'sensors', 'sensors_overlap']


def coverage_row(r, window_days, sensors, overlap):
    span_days = (r['last_day'] - r['first_day']).days + 1
    return [r[k] for k in KEY] + [
        r['first_day'], r['last_day'], r['years_with_data'], r['days_with_data'], span_days,
        r['hours'], r['good_hours'], pct(r['hours'], 24 * span_days),
        pct(r['hours'], 24 * window_days), pct(r['good_hours'], 24 * window_days),
        r['days_present_ok'], r['days_good_ok'], pct(r['days_present_ok'], span_days),
        pct(r['days_present_ok'], window_days), pct(r['days_good_ok'], window_days),
        r['rows'], r['good_rows'], pct(r['good_rows'], r['rows']), r['null_values'],
        sensors, overlap]


def find_swaps(segments):
    """From sensor segments, list overlaps and target sensor changes."""
    by_series = defaultdict(list)
    for s in segments:
        by_series[tuple(s[k] for k in KEY)].append(dict(
            sensor=s['sensor'], first_ts=datetime.strptime(s['first_ts'], TS_FORMAT_PYTHON),
            last_ts=datetime.strptime(s['last_ts'], TS_FORMAT_PYTHON)))
    sensors, overlaps, swaps = {}, {}, []
    for key, items in by_series.items():
        items.sort(key=lambda s: s['first_ts'])
        sensors[key] = len(items)
        overlaps[key] = any(a['last_ts'] >= b['first_ts'] for a, b in zip(items, items[1:]))
        if is_target(key[2], key[3]):
            for a, b in zip(items, items[1:]):
                swaps.append(key + (b['first_ts'].date(), a['sensor'], b['sensor'],
                                    round((b['first_ts'] - a['last_ts']).total_seconds() / 3600, 1)))
    return sensors, overlaps, swaps


def swap_jumps(spark, F, daily, swaps):
    """Mean good value in the days before and after each target sensor change."""
    schema = ('network string, station string, variable string, depth_from double, '
              'depth_to double, swap_day date, old_sensor string, new_sensor string, gap_hours double')
    s = F.broadcast(spark.createDataFrame(swaps, schema))
    d = daily.where(F.col('good_mean').isNotNull())
    before = F.col('day') < F.col('swap_day')
    near = ((F.col('day') >= F.date_sub('swap_day', SWAP_WINDOW_DAYS))
            & (F.col('day') < F.date_add('swap_day', SWAP_WINDOW_DAYS)))
    return (s.join(d, KEY, 'left').where(near | F.col('day').isNull())
             .groupBy(*KEY, 'swap_day', 'old_sensor', 'new_sensor', 'gap_hours').agg(
                 F.count(F.when(before, 1)).alias('days_before'),
                 F.count(F.when(~before, 1)).alias('days_after'),
                 F.round(F.avg(F.when(before, F.col('good_mean'))), 4).alias('mean_before'),
                 F.round(F.avg(F.when(~before, F.col('good_mean'))), 4).alias('mean_after'),
                 F.round(F.stddev(F.when(before, F.col('good_mean'))), 4).alias('std_before'))
             .withColumn('jump', F.round(F.col('mean_after') - F.col('mean_before'), 4))
             .orderBy('network', 'station', 'swap_day'))


def flags_vs_soil_temp(F, m, target):
    """Target readings by exact flag string and in-situ soil temperature state."""
    near_target = F.abs(F.col('depth_from') - TARGET_DEPTH_M) < DEPTH_TOLERANCE_M
    join_on = ['network', 'station', 'ts_utc']
    temp = (m.where((F.col('variable') == SOIL_TEMPERATURE) & near_target)
             .groupBy(*join_on).agg(F.min('value').alias('soil_temp_c')))
    state = (F.when(F.col('soil_temp_c').isNull(), F.lit('no_soil_temp'))
              .when(F.col('soil_temp_c') < 0, F.lit('below_0C')).otherwise(F.lit('at_or_above_0C')))
    return (target.select(*join_on, 'ismn_flag').join(temp, join_on, 'left')
                  .withColumn('soil_temp_state', state)
                  .groupBy('network', 'ismn_flag', 'soil_temp_state').agg(F.count('*').alias('rows'))
                  .orderBy('network', F.desc('rows')))


def missing_by_variable(coverage_rows, window_days):
    """Three kinds of missing per network and variable: stations without the
    variable, hours absent, and readings present but null or not flagged G."""
    col = {name: i for i, name in enumerate(COVERAGE_HEADER)}
    stations = defaultdict(set)
    groups = defaultdict(lambda: defaultdict(float))
    having = defaultdict(set)
    for r in coverage_rows:
        network, variable = r[col['network']], r[col['variable']]
        stations[network].add(r[col['station']])
        having[(network, variable)].add(r[col['station']])
        g = groups[(network, variable)]
        g['series'] += 1
        g['hours'] += r[col['hours']]
        g['span_hours'] += 24 * r[col['span_days']]
        g['rows'] += r[col['rows']]
        g['good_rows'] += r[col['good_rows']]
        g['null_values'] += r[col['null_values']]
    out = []
    for network in stations:
        for variable in {v for _, v in groups}:
            groups[(network, variable)]          # creates an all-zero entry when absent
    for (network, variable), g in sorted(groups.items()):
        total = len(stations[network])
        have = len(having[(network, variable)])
        window_hours = 24 * window_days * g['series']
        out.append([network, variable, total, have, pct(total - have, total), int(g['series']),
                    int(g['hours']), pct(g['span_hours'] - g['hours'], g['span_hours']),
                    pct(window_hours - g['hours'], window_hours),
                    int(g['null_values']), pct(g['null_values'], g['rows']),
                    pct(g['rows'] - g['good_rows'], g['rows'])])
    return out


def main():
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession, Window, functions as F
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--input-root', required=True,
                        help='Ingest run folder or URI that contains measurements/')
    parser.add_argument('--out', required=True, help='NEW local folder for the CSVs')
    parser.add_argument('--start-date', default='2016-12-01', help='Inclusive UTC date')
    parser.add_argument('--end-date', default='2026-11-30', help='Inclusive UTC date')
    parser.add_argument('--min-coverage', type=float, default=0.8,
                        help='Share of the 24 hours a day needs to pass')
    parser.add_argument('--label', default='', help='Free text stored in run_info.json')
    args = parser.parse_args()
    try:
        start = datetime.strptime(args.start_date, '%Y-%m-%d').replace(tzinfo=timezone.utc)
        end = datetime.strptime(args.end_date, '%Y-%m-%d').replace(tzinfo=timezone.utc) + timedelta(days=1)
    except ValueError:
        parser.error('Dates must be valid YYYY-MM-DD dates')
    if start >= end:
        parser.error('start-date must not be after end-date')
    if not 0 < args.min_coverage <= 1:
        parser.error('min-coverage must be in (0, 1]')
    window_days = (end - start).days
    min_hours = math.ceil(args.min_coverage * 24 - 1e-9)
    root = args.input_root.rstrip('/')
    if not urlparse(root).scheme:
        root = Path(root).resolve().as_uri()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=False)
    started = perf_counter()
    started_utc = datetime.now(timezone.utc).isoformat()
    spark = SparkSession.builder.appName('CS435-issue3-audit').config(
        'spark.sql.session.timeZone', 'UTC').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try:
        m = (spark.read.parquet(root + '/measurements')
                  .where((F.col('ts_utc') >= F.lit(start.strftime('%Y-%m-%d')).cast('timestamp'))
                         & (F.col('ts_utc') < F.lit(end.strftime('%Y-%m-%d')).cast('timestamp')))
                  .withColumn('day', F.to_date('ts_utc'))
                  .withColumn('is_good', F.coalesce(F.col('ismn_flag') == 'G', F.lit(False))))
        target = m.where((F.col('variable') == TARGET_VARIABLE)
                         & (F.abs(F.col('depth_from') - TARGET_DEPTH_M) < DEPTH_TOLERANCE_M))
        written = {}

        # 1. Flags.
        flag_header = ['flag', 'rows', 'total_rows', 'pct']
        all_flags = flag_shares(F, m, ['network', 'variable']).collect()
        written['flags_by_network.csv'] = write_csv(
            out / 'flags_by_network.csv', ['network', 'variable'] + flag_header,
            [[r[c] for c in ['network', 'variable'] + flag_header] for r in all_flags])
        input_rows = sum({(r['network'], r['variable']): r['total_rows'] for r in all_flags}.values())
        if not input_rows:
            raise ValueError('No measurement rows in the requested date range')
        target_flags = flag_shares(F, target, ['network']).collect()
        written['flags_target_by_network.csv'] = write_csv(
            out / 'flags_target_by_network.csv', ['network'] + flag_header,
            [[r[c] for c in ['network'] + flag_header] for r in target_flags])
        by_month = flag_shares(F, target.withColumn('month', F.month('ts_utc')), ['network', 'month']).collect()
        written['flags_target_by_month.csv'] = write_csv(
            out / 'flags_target_by_month.csv', ['network', 'month'] + flag_header,
            [[r[c] for c in ['network', 'month'] + flag_header] for r in by_month])
        combo_header = ['network', 'ismn_flag', 'rows', 'total_rows', 'pct']
        written['flag_combos_target.csv'] = write_csv(
            out / 'flag_combos_target.csv', combo_header,
            [[r[c] for c in combo_header] for r in combo_shares(F, target, ['network']).collect()])

        # 2. Coverage, and 3. sensors. One full pass feeds both.
        per_sensor = sensor_days(F, m).persist(StorageLevel.MEMORY_AND_DISK)
        daily = series_days(F, per_sensor).persist(StorageLevel.MEMORY_AND_DISK)
        segments = per_sensor.groupBy(*KEY, 'sensor').agg(
            F.date_format(F.min('first_ts'), TS_FORMAT_SPARK).alias('first_ts'),
            F.date_format(F.max('last_ts'), TS_FORMAT_SPARK).alias('last_ts'),
            F.sum('rows').alias('rows'), F.count('*').alias('days_with_data')
        ).orderBy(*KEY, 'first_ts').collect()
        segment_header = KEY + ['sensor', 'first_ts', 'last_ts', 'rows', 'days_with_data']
        written['sensor_segments.csv'] = write_csv(
            out / 'sensor_segments.csv', segment_header, [[s[c] for c in segment_header] for s in segments])
        sensors, overlaps, swaps = find_swaps(segments)

        totals = series_totals(F, daily, min_hours).orderBy(*KEY).collect()
        coverage = [coverage_row(r, window_days, sensors.get(tuple(r[k] for k in KEY), 0),
                                 overlaps.get(tuple(r[k] for k in KEY), False)) for r in totals]
        written['series_coverage.csv'] = write_csv(out / 'series_coverage.csv', COVERAGE_HEADER, coverage)
        target_coverage = [r for r in coverage if is_target(r[2], r[3])]
        written['station_coverage.csv'] = write_csv(out / 'station_coverage.csv', COVERAGE_HEADER, target_coverage)

        # When is the target usable, station by station?
        target_days = target_station_days(F, daily, min_hours)
        month_rows = []
        for r in station_months(F, target_days).collect():
            in_window = days_of_month_in_window(r['month'], start.date(), end.date())
            month_rows.append([r['network'], r['station'], r['month'], in_window, r['days_with_data'],
                               r['days_present_ok'], r['days_good_ok'],
                               pct(r['days_present_ok'], in_window), pct(r['days_good_ok'], in_window),
                               r['hours'], r['good_hours']])
        written['station_months.csv'] = write_csv(
            out / 'station_months.csv',
            ['network', 'station', 'month', 'days_in_month', 'days_with_data', 'days_present_ok',
             'days_good_ok', 'pct_days_present_ok', 'pct_days_good_ok', 'hours', 'good_hours'], month_rows)
        run_header = ['network', 'station', 'first_day', 'last_day', 'days']
        run_rows = [[r[c] for c in run_header] for r in good_runs(F, Window, target_days).collect()]
        written['station_good_runs.csv'] = write_csv(out / 'station_good_runs.csv', run_header, run_rows)

        swap_header = KEY + ['swap_day', 'old_sensor', 'new_sensor', 'gap_hours', 'days_before',
                             'days_after', 'mean_before', 'mean_after', 'std_before', 'jump']
        swap_rows = ([[r[c] for c in swap_header] for r in swap_jumps(spark, F, daily, swaps).collect()]
                     if swaps else [])
        written['sensor_swaps.csv'] = write_csv(out / 'sensor_swaps.csv', swap_header, swap_rows)

        # 4. Non-G flags against the station's own soil temperature.
        temp_rows = flags_vs_soil_temp(F, m, target).collect()
        target_rows = defaultdict(int)
        for r in temp_rows:
            target_rows[r['network']] += r['rows']
        written['target_flags_vs_soil_temp.csv'] = write_csv(
            out / 'target_flags_vs_soil_temp.csv',
            ['network', 'ismn_flag', 'soil_temp_state', 'rows', 'pct_of_network_target_rows'],
            [[r['network'], r['ismn_flag'], r['soil_temp_state'], r['rows'],
              pct(r['rows'], target_rows[r['network']])] for r in temp_rows])

        # 5. Missing data per variable.
        written['missing_by_variable.csv'] = write_csv(
            out / 'missing_by_variable.csv',
            ['network', 'variable', 'stations_in_network', 'stations_with_variable',
             'pct_stations_without_variable', 'series', 'hours_present', 'pct_hours_missing_span',
             'pct_hours_missing_window', 'null_values', 'pct_rows_null', 'pct_rows_not_good'],
            missing_by_variable(coverage, window_days))

        unfrozen = [r for r in temp_rows if r['soil_temp_state'] == 'at_or_above_0C']
        col = {name: i for i, name in enumerate(COVERAGE_HEADER)}
        all_target = sum(target_rows.values())
        headline = dict(
            target_rows=all_target,
            target_pct_good=pct(sum(r['rows'] for r in temp_rows if r['ismn_flag'] == 'G'), all_target),
            target_pct_good_among_unfrozen=pct(sum(r['rows'] for r in unfrozen if r['ismn_flag'] == 'G'),
                                               sum(r['rows'] for r in unfrozen)),
            target_rows_d03_only_but_unfrozen=sum(r['rows'] for r in unfrozen if r['ismn_flag'] == 'D03'),
            target_stations=len(target_coverage),
            target_station_days_window=len(target_coverage) * window_days,
            target_days_present_ok=sum(r[col['days_present_ok']] for r in target_coverage),
            target_days_good_ok=sum(r[col['days_good_ok']] for r in target_coverage),
            target_good_runs=len(run_rows),
            target_good_run_days=sum(r[4] for r in run_rows),
            target_longest_good_run_days=max((r[4] for r in run_rows), default=0),
            series_with_overlapping_sensors=sum(overlaps.values()),
            target_sensor_swaps=len(swaps))
        info = dict(
            issue=3, label=args.label, started_utc=started_utc, input_root=root, out=str(out.resolve()),
            start_date_inclusive_utc=args.start_date, end_date_inclusive_utc=args.end_date,
            window_days=window_days, min_coverage=args.min_coverage, min_hours_per_day=min_hours,
            target=dict(variable=TARGET_VARIABLE, depth_m=TARGET_DEPTH_M, tolerance_m=DEPTH_TOLERANCE_M),
            swap_window_days=SWAP_WINDOW_DAYS, input_measurement_rows=input_rows,
            series=len(coverage), headline=headline, rows_written=written,
            spark_version=spark.version, master=spark.sparkContext.master, git_commit=git_commit(),
            wall_clock_seconds=round(perf_counter() - started, 3))
        (out / 'run_info.json').write_text(json.dumps(info, indent=2, default=str))
        print('\nSUMMARY\n' + json.dumps(info, indent=2, default=str))
        daily.unpersist()
        per_sensor.unpersist()
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
