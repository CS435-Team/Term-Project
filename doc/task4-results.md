# Task #4: raw ISMN ingestion results

## Scope
SNOTEL + USCRN; Colorado, Utah, New Mexico, Arizona.
Dates: 2016-12-01 through 2026-11-30 inclusive, UTC.
Colorado is the development subset; all four states are the final subset.

## Results

| Metric | Colorado | Southwest |
|---|---:|---:|
| Measurement files | 1,833 | 5,537 |
| Measurement rows | 43,283,500 | 173,126,571 |
| SNOTEL stations | 52 | 219 |
| USCRN stations | 6 | 14 |
| Static metadata rows | 870 | 3,495 |
| Output disk usage, approximate | 411 MiB | 1.8 GiB |
| Runtime, seconds | 1471.515 | 6038.663 |

## Environment
Helena; Spark 4.1.1; Java 17.
Spark master: local[2], two local threads.
Driver memory: 2g. Input partitions: 4.
Executor settings were not explicitly configured.
These runs are ingestion validation, not distributed scaling experiments.

## Outputs
Under /s/bach/d/under/C837736145/cs435-project-ingest/:
- Colorado: 20261202T090854002242Z
- Southwest: 20261202T182604024040Z

Each contains:
- measurements/: Parquet partitioned by network and variable.
- station_metadata/: static attributes, including soil and climate metadata.
- station_locations/: station coordinates.
- run_summary/: JSON counts, date bounds, resources and runtime.

All depths, sensor identities, quality flags, raw value strings and source
file/line references are retained. No quality filtering, frozen-soil
exclusion, sensor consolidation or daily aggregation has been applied.

## Verification
Both datasets:
- Independently counted dated raw records; exact match to Parquet counts.
- Verified Parquet schema during ingestion.
- Timestamp range: 2016-12-01 00:00:00 through 2026-11-30 23:00:00 UTC.
- Zero null or out-of-range timestamps.
- Confirmed expected station counts.
- Zero measurement stations missing static metadata.

Southwest:
- Census state-polygon selection confirmed 233 stations.
- Twelve raw-to-Parquet spot-checks passed across SNOTEL soil moisture,
  Cascade#2 snow depth, USCRN soil moisture and precipitation.
- Spot-checks compared timestamps as UTC epoch seconds, raw values,
  quality flags, coordinates, depths and source-line references.

## Reproduction
Use extract_scope.py to select stations from the source ZIP.
It saves Census boundaries and a station/file manifest with the raw subset.
Use --states CO for development or --states CO UT NM AZ for Southwest.
Then run:

```bash
PYSPARK_PYTHON="$(command -v python)" spark-submit \
  --master 'local[2]' --driver-memory 2g parse_raw_spark.py \
  --input-root "file://$HOME/cs435-data/southwest-raw" \
  --networks SNOTEL USCRN \
  --start-date 2016-12-01 --end-date 2026-11-30 \
  --min-partitions 4

```

Raw inputs retain available history; the parser applies the date bounds.
Raw data and generated Parquet remain outside Git.

## Teammate handoff
Download the Colorado or Southwest archive from Teams and upload it to
your SSH account. Extract each into a separate directory:

```bash
mkdir -p colorado-parquet southwest-parquet
tar -xzf colorado-parquet-20161201-20261130.tar.gz -C colorado-parquet
tar -xzf southwest-parquet-20161201-20261130.tar.gz -C southwest-parquet
```

Read the complete measurements/ directory with Spark to discover partition
columns. Colorado is included in Southwest; do not combine the datasets.
Station joins use network + station. Timestamps are UTC.

## Limitations
wholeTextFiles loads each individual input file whole.
Verification scripts reference the original run paths; adjust for other copies.
Spot-checks cover selected records, not every field of every record.
Quality/coverage audit decisions belong to #3; cleaning and daily aggregation
belong to #5.
