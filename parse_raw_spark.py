"""Issue #4: ingest ISMN header-values files without quality filtering.

Supports local file:// inputs and hdfs:// inputs. Input root must contain
NETWORK/STATION/*.stm and *_static_variables.csv. wholeTextFiles holds one file
per worker record, so extremely large individual files need a streaming adapter.
"""
import argparse
import csv
import io
import json
import math
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from urllib.parse import unquote, urlparse


VARIABLES = {'sm': 'soil_moisture', 'ts': 'soil_temperature',
             'ta': 'air_temperature', 'p': 'precipitation',
             'sd': 'snow_depth', 'sweq': 'snow_water_equivalent',
             'su': 'soil_suction', 'tsf': 'surface_temperature'}


def number(text):
    if text is None or text.strip().lower() in ('', 'none', 'nan', 'na'):
        return None
    value = float(text)
    return value if math.isfinite(value) else None


def file_identity(uri):
    # Hadoop may return literal '#' characters in station paths (Cascade#2).
    # These are filename characters, not URI fragments.
    path = unquote(urlparse(uri, allow_fragments=False).path)
    network, station, name = path.rsplit('/', 3)[-3:]
    return network, station, name


def parse_measurement(item, start_date=None, end_date=None):
    uri, content = item
    network, station, name = file_identity(uri)
    # Parse the fixed filename suffix from the right; station names may contain underscores.
    suffix = name.removesuffix('.stm').rsplit('_', 8)
    if len(suffix) != 9 or suffix[1] not in VARIABLES:
        raise ValueError(f'Unsupported filename/variable; add an adapter: {uri}')
    _, code, filename_from, filename_to, instrument, redundancy, replacement, start, end = suffix
    lines = iter(content.splitlines())
    header = next(lines, '').split(maxsplit=8)
    if len(header) < 8 or header[1] != network:
        raise ValueError(f'Unsupported header format: {uri}')
    lat, lon, elev, depth_from, depth_to = map(float, header[3:8])
    if not all(math.isfinite(v) for v in (lat, lon, elev, depth_from, depth_to)):
        raise ValueError(f'Nonfinite header metadata: {uri}')
    if not (-90 <= lat <= 90 and -180 <= lon <= 180 and depth_from <= depth_to):
        raise ValueError(f'Invalid location/depth metadata: {uri}')
    if abs(depth_from-float(filename_from)) > 1e-6 or abs(depth_to-float(filename_to)) > 1e-6:
        raise ValueError(f'Filename/header depths disagree: {uri}')
    sensor = f'{instrument}_{redundancy}_{replacement}'
    for line_number, line in enumerate(lines, 2):
        if not line.strip():
            continue
        fields = line.split()
        if len(fields) not in (4, 5):
            raise ValueError(f'Unsupported record format: {uri}:{line_number}')
        try:
            timestamp = datetime.strptime(' '.join(fields[:2]), '%Y/%m/%d %H:%M').replace(tzinfo=timezone.utc)
            if start_date is not None and timestamp < start_date:
                continue
            if end_date is not None and timestamp >= end_date:
                continue
            value = number(fields[2])
        except ValueError as exc:
            raise ValueError(f'Invalid timestamp/value: {uri}:{line_number}: {line}') from exc
        yield (network, station, lat, lon, elev, VARIABLES[code], depth_from,
               depth_to, sensor, timestamp, value, fields[3],
               fields[4] if len(fields) == 5 else None, uri, line_number,
               header[2], fields[2])


def parse_static(item):
    uri, content = item
    network, station, _ = file_identity(uri)
    reader = csv.DictReader(io.StringIO(content), delimiter=';', quoting=csv.QUOTE_NONE)
    required = {'quantity_name', 'unit', 'depth_from[m]', 'depth_to[m]', 'value'}
    if not required.issubset(reader.fieldnames or []):
        raise ValueError(f'Unsupported static metadata columns: {uri}')
    for row in reader:
        if not row.get('quantity_name'):
            continue
        # Keep different soil layers, land-cover years and climate sources separate.
        yield (network, station, row['quantity_name'], row.get('unit'),
               number(row.get('depth_from[m]')), number(row.get('depth_to[m]')),
               row.get('value'), row.get('description'), row.get('quantity_source_name'),
               row.get('quantity_source_version'), uri,
               json.dumps({k: v for k, v in row.items() if k}, sort_keys=True))


def main():
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession, functions as F
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input-root', default=Path.cwd().as_uri())
    parser.add_argument('--networks', nargs='+', default=['SNOTEL', 'USCRN'])
    parser.add_argument('--output', help='New output URI; must not already exist')
    parser.add_argument('--min-partitions', type=int, default=4)
    parser.add_argument('--shared-file-system', action='store_true',
                        help='Allow file:// cluster paths verified accessible on every worker')
    parser.add_argument('--start-date', help='Inclusive UTC date, YYYY-MM-DD')
    parser.add_argument('--end-date', help='Inclusive UTC date, YYYY-MM-DD')
    args = parser.parse_args()
    try:
        start_date = (datetime.strptime(args.start_date, '%Y-%m-%d').replace(tzinfo=timezone.utc)
                      if args.start_date else None)
        end_date = (datetime.strptime(args.end_date, '%Y-%m-%d').replace(tzinfo=timezone.utc)
                    + timedelta(days=1) if args.end_date else None)
    except ValueError:
        parser.error('Dates must be valid YYYY-MM-DD dates')
    if start_date and end_date and start_date >= end_date:
        parser.error('start-date must not be after end-date')
    if args.min_partitions < 1:
        parser.error('min-partitions must be positive')
    if any(not re.fullmatch(r'[A-Za-z0-9_-]+', n) for n in args.networks):
        parser.error('Network names must contain only letters, numbers, underscores or hyphens')
    root = args.input_root.rstrip('/')
    if not urlparse(root).scheme:
        root = Path(root).resolve().as_uri()
    run = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    output = args.output or (Path.home() / 'cs435-project-ingest' / run).as_uri()
    if not urlparse(output).scheme:
        output = Path(output).resolve().as_uri()
    output = output.rstrip('/')
    started = perf_counter()
    spark = SparkSession.builder.appName('CS435-issue4-ingest').config(
        'spark.sql.session.timeZone', 'UTC').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    try:
        if (not sc.master.startswith('local')
                and (root.startswith('file:') or output.startswith('file:'))
                and not args.shared_file_system):
            raise ValueError('Cluster runs require shared filesystem URIs, such as hdfs://, for input and output')
        jpath = spark._jvm.org.apache.hadoop.fs.Path(output)
        fs = jpath.getFileSystem(sc._jsc.hadoopConfiguration())
        if fs.exists(jpath):
            raise FileExistsError(f'Output already exists: {output}')
        network_glob = args.networks[0] if len(args.networks) == 1 else '{'+','.join(args.networks)+'}'
        files = sc.wholeTextFiles(f'{root}/{network_glob}/*/*.stm', args.min_partitions)
        files = files.persist(StorageLevel.DISK_ONLY)
        input_files = files.count()
        if not input_files:
            raise ValueError('No measurement files found')
        records = files.flatMap(
            lambda item: parse_measurement(item, start_date, end_date)
        ).persist(StorageLevel.DISK_ONLY)
        input_rows = records.count()
        if not input_rows:
            raise ValueError('No measurement records in the requested date range')
        schema = ('network string, station string, lat double, lon double, elev double, '
                  'variable string, depth_from double, depth_to double, sensor string, '
                  'ts_utc timestamp, value double, ismn_flag string, provider_flag string, '
                  'source_file string, source_line long, station_header string, value_raw string')
        measurements = spark.createDataFrame(records, schema)
        output_rows = measurements.count()
        if output_rows != input_rows:
            raise AssertionError('Parsing changed the measurement row count')
        static_files = sc.wholeTextFiles(f'{root}/{network_glob}/*/*_static_variables.csv', args.min_partitions)
        static_schema = ('network string, station string, quantity string, unit string, '
                         'depth_from double, depth_to double, value string, description string, '
                         'source_name string, source_version string, source_file string, source_fields_json string')
        static = spark.createDataFrame(static_files.flatMap(parse_static), static_schema)
        static_rows = static.count()
        locations = measurements.select('network', 'station', 'lat', 'lon', 'elev').distinct()
        missing_static = locations.select('network', 'station').distinct().join(
            static.select('network', 'station').distinct(), ['network', 'station'], 'left_anti').count()
        if missing_static:
            raise ValueError(f'{missing_static} stations have no static metadata')

        measurements.write.mode('errorifexists').partitionBy('network', 'variable').parquet(output+'/measurements')
        static.write.mode('errorifexists').partitionBy('network').parquet(output+'/station_metadata')
        locations.write.mode('errorifexists').parquet(output+'/station_locations')
        readback = spark.read.parquet(output+'/measurements')
        readback_rows = readback.count()
        expected_types = {f.name: f.dataType.simpleString() for f in measurements.schema}
        actual_types = {f.name: f.dataType.simpleString() for f in readback.schema}
        if readback_rows != input_rows or actual_types != expected_types:
            raise AssertionError('Parquet readback schema/count mismatch')
        config_keys = ['spark.executor.instances', 'spark.executor.cores', 'spark.executor.memory',
                       'spark.cores.max', 'spark.driver.memory', 'spark.dynamicAllocation.enabled']
        summary = dict(shared_file_system=args.shared_file_system,
                       input_root=root, output=output, input_files=input_files,
                       start_date_inclusive_utc=args.start_date,
                       end_date_inclusive_utc=args.end_date,
                       row_count_scope='Parsed records within requested dates, before quality filtering',
                       input_measurement_rows=input_rows, output_measurement_rows=readback_rows,
                       static_metadata_rows=static_rows, station_location_rows=locations.count(),
                       quality_filtering=False, spark_version=spark.version, master=sc.master,
                       requested_min_partitions=args.min_partitions,
                       actual_input_partitions=files.getNumPartitions(),
                       spark_config={k: sc.getConf().get(k, 'not explicitly set') for k in config_keys},
                       wall_clock_seconds=round(perf_counter()-started, 3))
        # Spark writes this on the same filesystem as the Parquet outputs.
        spark.createDataFrame([(json.dumps(summary, indent=2),)], 'value string').coalesce(1).write.text(output+'/run_summary')
        print('\nSUMMARY\n'+json.dumps(summary, indent=2))
        readback.printSchema()
        readback.groupBy('network', 'variable').count().show(truncate=False)
        files.unpersist()
        records.unpersist()
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
