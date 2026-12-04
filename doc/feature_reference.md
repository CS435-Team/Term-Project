# ISMN dataset reference

What each network measures, what is fixed per station, and what the model uses.
Four Corners (CO, UT, NM, AZ): 219 SNOTEL + 14 USCRN stations, 2016-12-01 to 2026-11-30 UTC.

## 1. Measured every hour

| Variable | Code | Unit | SNOTEL | USCRN | Hours missing (SNOTEL / USCRN) | Not flagged good (SNOTEL / USCRN) |
|---|---|---|---|---|---:|---:|
| Soil moisture | `sm` | m³/m³ | 5, 20, 51 cm: 217 to 219 stations; 10, 102 cm: 23 stations | 5, 10 cm: all 14 stations; 20, 50, 100 cm: 10 stations | 10.5% / 15.4% | 46.6% / 17.2% |
| Soil temperature | `ts` | °C | same depths as soil moisture | same depths as soil moisture | 9.9% / 8.1% | 0.3% / 0.0% |
| Air temperature | `ta` | °C | all 219 stations | all 14 stations | 6.0% / 3.9% | 0.0% / 0.0% |
| Precipitation | `p` | mm * | none | all 14 stations | none / 4.1% | none / 0.0% |
| Snow depth | `sd` | mm * | all 219 stations | none | 17.3% / none | 17.5% / none |
| Snow water equivalent | `sweq` | mm * | all 219 stations | none | 15.2% / none | 14.7% / none |
| Surface temperature | `tsf` | °C | none | all 14 stations | none / 3.7% | none / 0.4% |

- Hours missing are against the whole 10-year window. Soil rows cover all depths.
- 2 SNOTEL stations have no sensor near 5 cm, the target depth.
- \* mm is the ISMN convention. Not yet checked against the data.

## 2. Fixed per station

| Attribute | Unit | SNOTEL | USCRN | Source and note |
|---|---|---|---|---|
| Latitude, longitude | degrees | every station | every station | sensor file header |
| Elevation | m | every station | every station | sensor file header |
| Clay, sand, silt fraction | % weight | every station | every station | HWSD v1.1; two layers: 0 to 0.3 m and 0.3 to 1 m |
| Organic carbon | % weight | every station | every station | HWSD v1.1; same two layers |
| Saturation | m³/m³ | every station | every station | HWSD v1.1; same two layers |
| Land cover class | code | every station | every station | ESA CCI; three years: 2000, 2005, 2010 |
| Climate class | code | every station | every station | Köppen-Geiger; 2007 and 2017 versions, which can differ |

- `station_metadata` holds 3,495 rows for 233 stations: 15 per station.
- "Every station" rests on that average and two files read by hand. Not checked station by station.

## 3. Model inputs

Built in `jobs/build_features.py` on 2026-12-03. Written and compiles; **not run yet**. The daily table from #5 arrived 2026-12-03 and still has to be copied to our HDFS.
One features table per horizon `H` = 1, 3 or 7 days ahead. Row `d` is the day predicted; the newest day a feature may use is `d − H`.

| Feature | Unit | SNOTEL | USCRN | Status | Note |
|---|---|---|---|---|---|
| **Target:** `sm_mean` on day `d` | m³/m³ | yes | yes | built | 5 cm daily mean; a day needs 20 good hours. Trained as Δ_H = `sm_mean` − `sm_mean_lag1` (proposed) |
| `sm_mean_lag1` | m³/m³ | yes | yes | built | newest known day, `d − H`; required, never filled; also the persistence baseline |
| `sm_mean_lag3`, `sm_mean_lag7` | m³/m³ | yes, with gaps | yes, with gaps | built | exact calendar lag, 2 and 6 days before lag 1; null if that day is missing. Used by the drop model |
| `sm_mean_lag3_fill`, `sm_mean_lag7_fill` | m³/m³ | yes | yes | built | exact value, else the nearest older one within 3 days. Used by the fill model |
| `sm_mean_lag3_age`, `sm_mean_lag7_age` | days | yes | yes | built | how much older than intended: 0 = exact, 1 to 3 = borrowed |
| `ts_mean_lag1`, `_lag3`, `_lag7` | °C | yes, with gaps | yes, with gaps | open | 5 cm soil temperature; built, still nullable: require or fill |
| `ta_mean_lag1`, `_lag3`, `_lag7` | °C | yes, with gaps | yes, with gaps | open | air temperature; same |
| `p_sum_1d`, `p_sum_3d`, `p_sum_7d` | mm * | filled with 0 | yes | built | rain total over the 1, 3, 7 days ending at lag 1; needs every day present |
| `has_precip` | 0 or 1 | always 0 | 1 when the 7-day total is complete | built | 0 means the three rain totals are placeholders |
| `sd_mean_lag1`, `sweq_mean_lag1` | mm * | yes, with gaps | filled with 0 | built | snow depth and snow water equivalent, lag 1 only |
| `has_snow` | 0 or 1 | 1 when both are present | always 0 | built | 0 means the two snow lags are placeholders |
| `doy_sin`, `doy_cos`, `month` | unitless | yes | yes | built | day of year as a point on a circle |
| `latitude`, `longitude`, `elevation` | degrees, m | yes | yes | built | fixed per station |
| `clay_fraction`, `sand_fraction`, `silt_fraction` | % weight | yes | yes | proposed | 0 to 0.3 m layer, the one holding the target |
| `climate_kg` | category | yes | yes | proposed | Köppen-Geiger 2017 version |
| `landcover` | category | yes | yes | proposed | ESA CCI 2010 |

Columns in the table that are not model inputs:

| Column | Use |
|---|---|
| `network`, `station`, `date`, `year` | keys for lags, splits and the 2026 hold-out. `station` is never a feature |
| `station_group` | train / val / test by whole station, from the team split (#8, `splits/stations.json`) |
| `time_group` | test from 2026-01-01 by the predicted day; rows predicting 2025-12-25 to 12-31 are dropped |
| `season` | DJF / MAM / JJA / SON, for breaking down the scores |
| `strict_ok` | exact lags 1, 3, 7 all present: the drop model's rows |
| `fill_ok` | filled lags 3 and 7 both present: the fill model's rows |

- Status: built = in the code as described; proposed = in the code, the choice not signed off; open = a choice still to make.
- Rows written: target and a real lag 1 present. Dropped rows are counted and printed.
- No same-day leak: every daily column except the keys and the target is dropped before writing.
- Experiments that use these columns: `doc/design.md`, "Lag experiments". Row counts per rule: `prep/NOTES.md` section 11.

Open items:
- `network` as a feature: the issue asks for a network indicator; the team said network is never a feature. Needs a team call.
- Training reads these columns through `jobs/model_common.py`. `jobs/train_linear.py` (persistence + linear baseline) is written; `jobs/train_rf.py` (forest) is not. Soil temp, air temp and static numbers are filled with the training median in the linear job.
- Splits are the team's (#8), applied by `scripts/splits.py`. No split is decided in the features job.
- Indicators are per row: a USCRN row with a gap in its rain week gets `has_precip` = 0.
- Static attributes come from the ingest folder (`station_locations/`, `station_metadata/`), not a csv.
- Upstream: the daily table is `daily_wide/` from Connor's `clean_daily_spark.py` (#5, branch `connor-daily-cleaning`, not merged). His final runs (2026-12-03, Colorado and Southwest) used `--sensor-policy concatenate`: replacement sensors joined end to end, overlapping hours rejected.
- Southwest `daily_wide/`: 805,107 station-days, 359,351 with soil moisture, 231 stations with moisture. Weather-only days stay in as rows with a null `sm_mean`.
- Frozen soil is already removed hour by hour in #5, and soil readings without a usable soil temperature are dropped there. The features job no longer filters on frozen soil itself.

## 4. Raw hourly table

`measurements/` Parquet, partitioned by `network` and `variable`. 17 columns.

| Group | Columns |
|---|---|
| Station | `network`, `station`, `lat`, `lon`, `elev`, `station_header` |
| Sensor | `variable`, `depth_from`, `depth_to`, `sensor` |
| Reading | `ts_utc`, `value`, `value_raw`, `ismn_flag`, `provider_flag` |
| Provenance | `source_file`, `source_line` |

## Sources

- `report/data/cluster/four_corners/missing_by_variable.csv` and `series_coverage.csv`
- `doc/task3-audit.md`, `doc/task4-results.md`, `parse_raw_spark.py`
- `jobs/build_features.py`, `jobs/train_rf.py`
- `doc/design.md` (lag experiments), `prep/NOTES.md` section 11
