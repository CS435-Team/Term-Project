# prep and the pipeline

How the raw ISMN archive becomes a model-ready feature table.

- Data lives **outside this repo** (`../ismn-data/`) and on HDFS. Never commit `.stm` files or archives.
- Every script takes its paths as arguments.
- Stats, splitting method, the network guide and the feature run: see [NOTES.md](NOTES.md).

## Stages

| # | Stage | Runs on | Script | Output |
|---|---|---|---|---|
| 0 | Copy one region's stations out of the archive | laptop | `subset_region.py` | `../ismn-data/<region>/<Network>/<Station>/`, `stations.csv` |
| 1 | Raw `.stm` to hourly Parquet (#4, Connor) | lab machine | `../parse_raw_spark.py` | `measurements/`, `station_metadata/`, `station_locations/` |
| 2 | Audit of missing data and quality flags (#3) | cluster | `../audit/audit_quality.py`, `../audit/audit_figures.py` | CSVs and figures in `../report/data/cluster/<region>/` |
| 3 | Station and time splits (#8) | laptop | `../scripts/make_splits.py`, `../scripts/splits.py` | `../splits/stations.json` |
| 4 | Hourly to daily: good rows, frozen hours out, 20-hour rule (#5, Connor) | lab machine | `../clean_daily_spark.py --sensor-policy concatenate` | `daily_wide/year=` |
| 5 | Lags, calendar, static columns, split labels (#6) | cluster | `../jobs/build_features.py` | `features_h<H>/station_group=/time_group=` |
| 6 | Baselines (#9): persistence, climatology, linear, Huber, linear per climate | cluster | `../jobs/train_linear.py` | `metrics.csv`, `coefficients.csv`, `climatology.csv`, `climate_classes.csv`, `imputation.csv`, `params.csv` |
| 7 | Report tables from a baselines run | laptop | `../scripts/task9_tables.py` | `tables/*.csv`, the tables in `../doc/task9-results.md` |
| – | Laptop audit of the raw files, before the Parquet existed | laptop | `data_audit.py` | six CSVs |

- Spark runs happen on the cluster, not on the laptop.
- On HDFS everything for the Southwest sits under `/ismn/four_corners`.
- Not used: `build_manifest.py`, `extract_archive.py` and `../jobs/parse_hourly.py` are unwritten skeletons from the first plan. Stage 1 replaced them.

## Scopes

`subset_region.py` copies whole stations by position:

| Option | Values | Notes |
|---|---|---|
| `--region` | `colorado`, `four_corners`, `conus`, `north_america` | nested; lat/lon boxes, plus state outlines for `four_corners` (CO, NM, UT, AZ) |
| `--keep-excluded` | flag | ICN, IOWA, AWDN and FLUXNET-AMERIFLUX are dropped by default (`networks.py`, reasons in NOTES.md) |
| `--dry-run` | flag | print the summary, copy nothing |
| `--in-place` | flag | trim an existing subset folder to the current rules |

Networks (SNOTEL + USCRN), dates and the 5 cm layer are applied later, in stages 1 and 4.

Measured on the full extraction (one header read per station, 2026-11-30):

| Scope | Stations | `.stm` files | Size | Networks |
|---|---|---|---|---|
| Colorado | 91 | 2,123 | 2.50 GB | 9 |
| Four Corners (CO, NM, UT, AZ; four networks dropped) | 402 | 7,703 | 11.49 GB | 10 |
| Lower 48 (`conus`) | 1,410 | 23,505 | 35.69 GB | 16 |
| North America | 1,530 | 26,346 | 39.86 GB | 17 |
| Whole archive | 3,332 | 37,533 | 49.5 GB | 91 |


## Run

```bash
DATA=../ismn-data/ismn-data-full

# 0. Colorado subset: every network, variable, depth and year
python -m prep.subset_region "$DATA" ../ismn-data/colorado --region colorado --dry-run   # look first
python -m prep.subset_region "$DATA" ../ismn-data/colorado --region colorado
# expected: 91 stations, 9 networks, 2,123 .stm files, 2.50 GB

# 5. features, on the cluster (the header of jobs/build_features.py lists every option)
spark-submit jobs/build_features.py hdfs:///ismn/four_corners/daily_wide \
    hdfs:///ismn/four_corners hdfs:///ismn/four_corners/features_h1 \
    --horizon 1 --report-dir <local folder>

# 6. baselines, on the cluster
spark-submit jobs/train_linear.py hdfs:///ismn/four_corners/features_h1 <local results folder> --variant drop

# 7. report tables, on the laptop, after fetching the results folder
python scripts/task9_tables.py report/data/cluster/task9/four_corners/h1/drop
```

## Folders

| Folder | What | Runs where |
|---|---|---|
| `prep/` | preparation scripts, no Spark | laptop |
| `jobs/` | Spark jobs: features and the linear baseline | cluster |
| `local/` | launchers for this laptop, gitignored | laptop |
| `report/` | the report and its data CSVs | laptop |

## Checks

- Full extraction matches the zip index: 40,872 files, 49,491,092,001 bytes.
- Features, horizon 1: 322,653 rows from 359,351 soil moisture days; every count is in `../report/data/cluster/features/four_corners/h1/`.

## Known quirks

- Tiny `.stm` files exist (header plus a handful of rows; 473 under 400 bytes in North America). None are header-only.
- Station name differs between header (`Berthoud_Summit`) and filename (`BerthoudSummit`).
- Station folders can contain `#` (`Lakefork#1`): quote them in `hdfs dfs` commands.
- Several sensors can share one station and depth (a replaced sensor). Stage 4 joins their histories end to end.
- Depths differ slightly across networks (0.0508 m vs 0.05 m).
- Air temperature sits at depth `-2.0` (2 m above ground).
- Variable codes in filenames: `sm`, `ts`, `ta`, `p`, `sd`, `sweq`, `tsf`, `su`.
- Precipitation (`p`) only in USCRN; snow depth and snow water equivalent only in SNOTEL.
- The ISMN flag field can hold several comma-joined codes.
