# prep and the pipeline

Turns the raw ISMN archive into Parquet tables and a model-ready feature table.

- Data lives **outside this repo** (`../ismn-data/`) and on HDFS. Never commit `.stm` files or archives.
- Every script takes its paths as arguments.
- Status: `regions.py`, `networks.py`, `subset_region.py` and `data_audit.py` work; the rest are skeletons with `TODO` bodies.
- Stats, splitting method and the network guide: see [NOTES.md](NOTES.md).

## Stages

| # | Stage | Runs on | Script | Output |
|---|---|---|---|---|
| 0 | Extract the archive | laptop | `unzip` / `extract_archive.py` | `../ismn-data/ismn-data-full/<Network>/<Station>/*.stm` |
| 0b | Copy one region's stations (working script) | laptop | `subset_region.py` | `../ismn-data/<region>/<Network>/<Station>/`, `stations.csv` |
| 1 | Build + scope the sensor-file manifest | laptop | `build_manifest.py` | manifest csv + station list |
| 2 | Upload raw files (gzipped) + manifest to HDFS | laptop, then cluster | not written yet | HDFS `<region>/raw/`, `<region>/manifest/` |
| 3 | Job A: parse rows, join manifest, year window | laptop (local mode) or cluster | `../jobs/parse_hourly.py` | `hourly/variable=/year=`, `rejects/` |
| 4 | Job B: good rows, frozen hours out, daily stats, 20-hour rule, pivot | Connor (#5) | `clean_daily_spark.py --sensor-policy concatenate` | `daily_wide/year=` |
| 5 | Job C: lags, calendar, static columns, team split labels | cluster | `../jobs/build_features.py` | `features/station_group=/time_group=` |
| 6 | Job D: persistence + linear baseline (random forest: team, not in this folder yet) | cluster | `../jobs/train_linear.py` | `metrics.csv`, `coefficients.csv`, `imputation.csv`, `params.csv` |
| – | Local audit of missing data and quality flags (working script) | laptop | `data_audit.py` | six CSVs for the report |

Jobs A–D are skeletons. Each region gets one self-contained root holding
`raw/`, `manifest/`, `hourly/`, `daily/`, `features/`, `rejects/`:
on the laptop `../ismn-work/<region>/` (raw stays in `../ismn-data/<region>/`),
on the cluster an HDFS folder per region.

Order of work: Colorado in local mode first (`local/run_colorado.sh STAGE`),
then North America on the cluster. The cluster quota is 36 GB and North
America is 39.7 GB as plain text, so its raw files must be uploaded gzipped
(`.stm.gz`, about 5 GB estimated); Job A reads those directly.

## Scopes

The manifest labels every sensor file, then filters. Filters combine with AND.

| Option | Values | Notes |
|---|---|---|
| `--region` | `colorado`, `four_corners`, `conus`, `north_america` | nested; lat/lon boxes, plus state outlines for `four_corners` (CO, NM, UT, AZ); `region` column holds the most specific label |
| `--hemisphere` | `north`, `south` | latitude >= 0 is north |
| `--networks` | e.g. `SNOTEL USCRN` | proposal scope is these two |
| `--keep-excluded` | flag | ICN, IOWA, AWDN and FLUXNET-AMERIFLUX are dropped by default (`networks.py`, reasons in NOTES.md) |
| `--depth-layers` | e.g. `0.05` | soil variables only; air temp, precipitation, snow are always kept |

Measured on the full extraction (one header read per station, 2026-11-30):

| Scope | Stations | `.stm` files | Size | Networks |
|---|---|---|---|---|
| Colorado | 91 | 2,123 | 2.50 GB | 9 |
| Four Corners (CO, NM, UT, AZ; four networks dropped) | 402 | 7,703 | 11.49 GB | 10 |
| Lower 48 (`conus`) | 1,410 | 23,505 | 35.69 GB | 16 |
| North America | 1,530 | 26,346 | 39.86 GB | 17 |
| Whole archive | 3,332 | 37,533 | 49.5 GB | 91 |

- Hemisphere and depth-layer counts: TODO, from `summarize_scope()`.

## Setup (laptop)

```bash
local/setup.sh        # venv at ../.venv + editable install of ../ismn (local/ is gitignored)
```

- `ismn` is only needed for stage 1, on the laptop. The cluster needs only PySpark.

## Run

```bash
DATA=../ismn-data/ismn-data-full

# 0b. Colorado subset: every network, variable, depth and year (trim later)
python -m prep.subset_region "$DATA" ../ismn-data/colorado --region colorado --dry-run   # look first
python -m prep.subset_region "$DATA" ../ismn-data/colorado --region colorado
# expected: 91 stations, 9 networks, 2,123 .stm files, 2.50 GB

# 1. manifest, e.g. Colorado, proposal networks, 5 cm soil layer
python -m prep.build_manifest "$DATA" ../ismn-data/manifests/colorado.csv --parallel \
    --region colorado --networks SNOTEL USCRN --depth-layers 0.05 \
    --station-list ../ismn-data/manifests/colorado_stations.txt

# 2-6 on the laptop, Colorado, Spark local mode (no venv activation needed)
local/run_colorado.sh paths        # show where everything goes
local/run_colorado.sh manifest
local/run_colorado.sh parse
local/run_colorado.sh daily
local/run_colorado.sh features
local/run_colorado.sh train

# 2-6 on the cluster: upload and spark-submit scripts are not written yet
```

## Folders

| Folder | What | Runs where |
|---|---|---|
| `prep/` | preparation scripts, no Spark | laptop |
| `jobs/` | Spark jobs A–D, same code everywhere | laptop (local mode) or cluster |
| `local/` | launchers for this laptop, gitignored | laptop |
| `report/` | the report and its data CSVs | laptop |

## Checks

- Row invariant: `total lines - header lines = parsed rows + rejected rows`.
- Old Colorado sample (committed in this repo, soil moisture only, 2022-2026): 2,307,389 lines - 182 headers = 2,307,207 rows; 1,121,343 flagged `G` only.
- Full extraction matches the zip index: 40,872 files, 49,491,092,001 bytes.

## Known quirks

- Tiny `.stm` files exist (header plus a handful of rows; 473 under 400 bytes in North America). None are header-only.
- Station name differs between header (`Berthoud_Summit`) and filename (`BerthoudSummit`); the manifest value is the key.
- Station folders can contain `#` (`Lakefork#1`): URL-encoded by Spark's `input_file_name()`, and worth testing with `hdfs dfs -put`.
- Several sensors can share one station and depth; `instrument` is part of the key.
- Depths differ slightly across networks (0.0508 m vs 0.05 m); use `depth_layer`.
- Air temperature sits at depth `-2.0` (2 m above ground).
- Variable codes in filenames: `sm`, `ts`, `ta`, `p`, `sd`, `sweq`, `tsf`, `su`.
- Precipitation (`p`) only in USCRN; snow depth and snow water equivalent only in SNOTEL.
- `ismn_flags` can hold several comma-joined codes.
