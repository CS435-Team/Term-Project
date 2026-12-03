# Task #3: quality and coverage audit

Status: **run on the cluster 2026-12-03** for Colorado and Four Corners (CO, UT, NM, AZ).
Every number below comes from the CSV named next to it, in `report/data/cluster/<region>/`.

## Findings at a glance

Target = soil moisture near 5 cm. "Good" = ISMN flag `G`. A day passes with at least 20 hours.

| | Colorado | Four Corners |
|---|---:|---:|
| Stations with the target | 56 | 231 |
| Target readings | 3,813,741 | 18,096,160 |
| Readings flagged good | 48.1% | 55.2% |
| Readings flagged good, unfrozen soil only | 61.0% | 64.9% |
| Station-days passing on any reading | 77.3% | 89.1% |
| Station-days passing on good readings | 31.5% | 42.9% |
| Stations with 80% of days passing on good readings | 0 | 2 |
| Longest unbroken run of good days | 154 | 344 |
| Sensors overlapping in time | 0 | 0 |
| Sensor swaps | 124 | 306 |
| `D03`-only readings on unfrozen soil (share of unfrozen readings) | 4.0% | 4.2% |

- The data is mostly there. What is lost is lost to flags, and mostly in winter.
- Almost no station passes a year-round 80% good-days rule. Coverage has to be judged per season or per run of days.
- No overlapping sensors: concatenating per station and depth is safe.
- Keeping `D03`-only rows would add about 4%. Not worth a special rule.

## Scope
Same data as task #4: SNOTEL + USCRN; CO, UT, NM, AZ; 2016-12-01 through 2026-11-30 UTC.
Target series: soil moisture at 0.0508 m (SNOTEL) / 0.05 m (USCRN).
Nothing is filtered here. The audit only counts.

## How to run

```bash
# On the cluster (ankara), then fetch the CSVs to the laptop
cluster/run_region.sh four_corners audit        # writes ~/cs435/ismn-audit/four_corners
local/fetch_results.sh                          # -> report/data/cluster/four_corners

# Or by hand: reads <input root>/measurements, writes CSVs + run_info.json to a NEW folder
PYSPARK_PYTHON="$(command -v python)" spark-submit \
  --master 'local[2]' --driver-memory 2g audit/audit_quality.py \
  --input-root "file://$HOME/cs435-project-ingest/20261202T182604024040Z" \
  --out "$HOME/cs435-audit/four_corners" --label four_corners

# Figures: no Spark, needs matplotlib
python audit/audit_figures.py report/data/cluster/four_corners
```

Colorado: same commands with `colorado`.

## Outputs

| File | Criterion | What it holds |
|---|---|---|
| `flags_by_network.csv` | 1 | % of readings by flag, per network and variable |
| `flags_target_by_network.csv` | 1 | same, target series only |
| `flags_target_by_month.csv` | 1 | target flags by calendar month |
| `flag_combos_target.csv` | 1 | exact flag strings such as `D01,D03` |
| `station_coverage.csv` | 2 | per station, target: years, % hours present, % days passing |
| `series_coverage.csv` | 2 | same for every variable and depth |
| `station_months.csv` | 2 | per station and month: days passing on any reading and on good readings |
| `station_good_runs.csv` | 2 | every unbroken run of good days, per station |
| `sensor_segments.csv` | 3 | first and last reading of every sensor |
| `sensor_swaps.csv` | 3 | target sensor changes, mean 30 days before and after |
| `target_flags_vs_soil_temp.csv` | 4 | target flag strings vs the station's own soil temperature |
| `missing_by_variable.csv` | 5 | missing rate per network and variable |
| `run_info.json` | record | settings, counts, headline numbers, Spark version, runtime |
| `figures/*.png` | report | `flags_target`, `good_by_month`, `station_days`, `missing_by_variable`, `station_months`, `stations_by_month` |

## Definitions
- Flag share = rows carrying the flag / all rows. Rows can carry several flags, so shares can sum past 100%.
- Hours = distinct clock hours with a reading (repeats and sub-hourly readings count once).
- A day passes with at least 20 hours (ceil of 0.8 x 24). Counted twice: any reading, and G only.
- Two denominators: the station's own first-to-last span, and the whole window (3,652 days).
- Missing has three levels: station never measures the variable; hours absent; reading present but null or not G.
- D01 / D02 / D03 = soil temp, air temp, modelled (GLDAS) soil temp below 0 C. D06-D10 = spikes, jumps, flat lines, plateaus.

## 1. Flags

Share of target readings carrying each flag (%):

| Region | Network | Readings | G | D01 | D02 | D03 | D05 | D10 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Colorado | SNOTEL | 3,443,994 | 44.3 | 22.8 | 42.8 | 36.0 | 3.9 | 3.4 |
| Colorado | USCRN | 369,747 | 83.7 | 0.2 | 12.5 | 6.6 | 1.9 | 0.0 |
| Four Corners | SNOTEL | 17,119,196 | 53.3 | 15.7 | 34.5 | 28.8 | 4.1 | 2.5 |
| Four Corners | USCRN | 976,964 | 89.0 | 0.2 | 8.4 | 3.7 | 1.4 | 0.0 |

Share flagged good, by calendar month (%):

| Region | Network | Jan | Feb | Mar | Apr | May | Jun | Jul | Aug | Sep | Oct | Nov | Dec |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Colorado | SNOTEL | 1 | 3 | 9 | 25 | 56 | 87 | 93 | 93 | 89 | 54 | 12 | 3 |
| Colorado | USCRN | 24 | 49 | 71 | 81 | 93 | 98 | 98 | 98 | 97 | 83 | 61 | 36 |
| Four Corners | SNOTEL | 4 | 9 | 21 | 45 | 73 | 93 | 96 | 96 | 93 | 69 | 29 | 9 |
| Four Corners | USCRN | 69 | 74 | 83 | 89 | 96 | 99 | 99 | 99 | 98 | 90 | 75 | 68 |

- Source: `flags_target_by_network.csv`, `flags_target_by_month.csv`. Figures: `flags_target.png`, `good_by_month.png`.
- The frozen-ground flags (D01, D02, D03) do nearly all the damage. Every other flag is under 5%.
- SNOTEL is close to unusable November to March and above 90% good June to September.
- USCRN is far cleaner, but it is only 6 (CO) / 14 (Four Corners) stations.
- Both earlier estimates hold: about 50% good over all rows (issue), about 65% good on unfrozen soil (design doc).

## 2. Coverage

| Region | Network | Stations | Median % hours present | Station-days passing, any reading | Station-days passing, good | Stations with 80% of days good |
|---|---|---:|---:|---:|---:|---:|
| Colorado | SNOTEL | 50 | 91.8 | 78.3% | 29.0% | 0 |
| Colorado | USCRN | 6 | 72.3 | 68.2% | 52.3% | 0 |
| Colorado | both | 56 | 88.7 | 77.3% | 31.5% | 0 |
| Four Corners | SNOTEL | 217 | 99.1 | 89.8% | 41.5% | 0 |
| Four Corners | USCRN | 14 | 82.1 | 77.4% | 64.5% | 2 |
| Four Corners | both | 231 | 98.7 | 89.1% | 42.9% | 2 |

Unbroken runs of good days (`station_good_runs.csv`):

| | Colorado | Four Corners |
|---|---:|---:|
| Runs | 6,740 | 36,701 |
| Median run length (days) | 3 | 3 |
| Runs of 30 days or more | 552 | 3,126 |
| Runs of 90 days or more | 103 | 682 |
| Share of good days inside runs of 30+ days | 52.7% | 57.0% |
| Longest run (days) | 154 | 344 |

- Source: `station_coverage.csv`. All percentages use the whole window (3,652 days per station). Figures: `station_days.png`, `station_months.png`, `stations_by_month.png`.
- The gap between "any reading" and "good" is what a G-only rule costs: 46 points in both regions.
- A year-round 80% rule keeps 0 of 56 stations in Colorado and 2 of 231 in Four Corners.
- Best single station: 63% of days good (Colorado), 95% (Four Corners).
- Good days come in summer blocks. About half sit in runs of 30 days or more; most runs are a few days.
- 2 SNOTEL stations per region have no sensor near 5 cm (52 vs 50 in Colorado, 219 vs 217 in Four Corners).

## 3. Sensors at the same depth

Raw-file check, Four Corners, all years (first and last timestamp per file, 5 cm soil moisture):

| Network | One file | Several, back to back | Several, overlapping |
|---|---:|---:|---:|
| SNOTEL | 12 | 205 | 0 |
| USCRN | 14 | 0 | 0 |

Spark check, inside the 2016-2026 window:

| | Colorado | Four Corners |
|---|---:|---:|
| Series with overlapping sensors | 0 | 0 |
| Target stations with more than one sensor | 48 of 56 | 131 of 231 |
| Sensor swaps found | 124 | 306 |
| Swaps with good data on both sides | 87 | 207 |
| Median jump at a swap (m3/m3) | 0.031 | 0.043 |
| Jumps larger than 2 x std before | 26 | 71 |
| Jumps larger than 0.10 m3/m3 | 14 | 35 |

- Source: `sensor_segments.csv`, `sensor_swaps.csv`, `run_info.json`.
- Sensors are replacements over time (Analog -> not-specified -> Digital), not duplicates. All swaps are SNOTEL.
- Decision: **concatenate** per station and depth. No picking, no averaging. Confirmed: 0 overlaps.
- Open risk: about a third of the measurable swaps show a jump larger than 2 x the std before. Some of that is season (30-day means on either side), some may be a real step at the swap. Not separated yet.
- `sensor_swaps.csv` lists fewer swaps than were found (115 of 124, 287 of 306). Not checked why; likely swaps with no good days nearby.

## 4. Keep any non-G flags?

| | Colorado | Four Corners |
|---|---:|---:|
| Target readings on unfrozen soil (in-situ soil temp at or above 0 C) | 2,984,921 | 15,302,517 |
| Of those, flagged good | 61.0% | 64.9% |
| Of those, flagged `D02,D03` | 14.1% | 13.4% |
| Of those, flagged `D02` only | 12.3% | 10.6% |
| Of those, flagged `D03` only | 4.0% (118,244) | 4.2% (643,120) |
| Readings on frozen soil | 785,466 | 2,683,257 |
| Readings with no soil temperature to compare | 43,354 | 110,386 |

- Source: `target_flags_vs_soil_temp.csv`, `run_info.json`.
- The design already drops frozen soil, so the fair number is the good share among unfrozen readings: 61% and 65%.
- Only candidate to keep was `D03` alone on unfrozen soil (the model says frozen, the station says not). It is about 4% of unfrozen readings.
- Decision by the rule set before the run: **keep G only**. 4% is not a large share.
- Still open: `D02` (air temp below 0 C) covers a quarter of the unfrozen readings, alone or with `D03`. Not proposed for keeping; noted as the largest loss after frozen soil itself.

## 5. Missing data per variable

Never measured: SNOTEL has no precipitation and no surface temperature. USCRN has no snow depth and no snow water equivalent.

| Network | Variable | % hours missing, CO | % hours missing, Four Corners | % readings not good, CO | % readings not good, Four Corners |
|---|---|---:|---:|---:|---:|
| SNOTEL | air temperature | 12.4 | 6.0 | 0.0 | 0.0 |
| SNOTEL | snow depth | 26.0 | 17.3 | 8.1 | 17.5 |
| SNOTEL | snow water equivalent | 18.8 | 15.2 | 5.5 | 14.7 |
| SNOTEL | soil moisture (all depths) | 21.5 | 10.5 | 55.3 | 46.6 |
| SNOTEL | soil temperature (all depths) | 19.6 | 9.9 | 0.8 | 0.3 |
| USCRN | air temperature | 4.5 | 3.9 | 0.0 | 0.0 |
| USCRN | precipitation | 4.7 | 4.1 | 0.0 | 0.0 |
| USCRN | soil moisture (all depths) | 18.4 | 15.4 | 22.9 | 17.2 |
| USCRN | soil temperature (all depths) | 8.3 | 8.1 | 0.0 | 0.0 |
| USCRN | surface temperature | 4.3 | 3.7 | 0.2 | 0.4 |

- Source: `missing_by_variable.csv`. Hours missing are against the whole window. Figure: `missing_by_variable.png`.
- Stations: SNOTEL 52 (CO) / 219 (Four Corners); USCRN 6 / 14.
- Precipitation exists only at USCRN: 6 of 58 stations in Colorado, 14 of 233 in Four Corners.
- No null values in any variable. Missing means absent hours or a non-G flag.
- Soil moisture is the only variable where flags matter much. Everything else is lost to absent hours.

## Run log

| Date | Dataset | Commit | Spark / master | Rows | Seconds | Output folder |
|---|---|---|---|---:|---:|---|
| 2026-12-03 | Colorado | uncommitted, on top of `644c80f` | 4.1.1 / `spark://ankara.cs.colostate.edu:30116` | 43,283,500 | 32.5 | `report/data/cluster/colorado` |
| 2026-12-03 | Four Corners | uncommitted, on top of `644c80f` | 4.1.1 / `spark://ankara.cs.colostate.edu:30116` | 173,126,571 | 61.6 | `report/data/cluster/four_corners` |

- From `run_info.json`. Its `git_commit` is empty: the code on the cluster is an rsync copy, not a checkout.
- Inputs: `hdfs:///ismn/colorado-parquet` and `hdfs:///ismn/four_corners`.
- Four Corners is 4 x the rows for 1.9 x the time.

## Limits
- Flags and coverage are counted on what the ingest kept. Rows outside the date window are not seen.
- `sensor_swaps.csv` compares 30-day means of G values only. A swap in winter can have no G days on one side.
- The soil temperature join uses the sensor near 5 cm. Stations without one show as `no_soil_temp`.
- Colorado is inside Four Corners. The two columns are not independent and must not be added.
- Smoke test used 3 made-up stations over 10 days; counts matched hand calculations.
