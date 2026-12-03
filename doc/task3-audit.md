# Task #3: quality and coverage audit

Status: tooling written and smoke-tested on made-up data. **Not yet run on the real Parquet.**
Every `TBD` below comes from a CSV named next to it.

## Scope
Same data as task #4: SNOTEL + USCRN; CO, UT, NM, AZ; 2016-12-01 through 2026-11-30 UTC.
Target series: soil moisture at 0.0508 m (SNOTEL) / 0.05 m (USCRN).
Nothing is filtered here. The audit only counts.

## How to run

```bash
# Spark job: reads <ingest run>/measurements, writes CSVs + run_info.json to a NEW folder
PYSPARK_PYTHON="$(command -v python)" spark-submit \
  --master 'local[2]' --driver-memory 2g audit/audit_quality.py \
  --input-root "file://$HOME/cs435-project-ingest/20261202T182604024040Z" \
  --out "$HOME/cs435-audit/southwest" --label southwest

# Figures: no Spark, needs matplotlib
python audit/audit_figures.py "$HOME/cs435-audit/southwest"
```

Colorado run: swap the ingest folder for `20261202T090854002242Z` and the label.
Copy the output folder into `report/data/audit_<label>/` to keep it with the report.

## Outputs

| File | Criterion | What it holds |
|---|---|---|
| `flags_by_network.csv` | 1 | % of readings by flag, per network and variable |
| `flags_target_by_network.csv` | 1 | same, target series only |
| `flags_target_by_month.csv` | 1 | target flags by calendar month |
| `flag_combos_target.csv` | 1 | exact flag strings such as `D01,D03` |
| `station_coverage.csv` | 2 | per station, target: years, % hours present, % days passing |
| `series_coverage.csv` | 2 | same for every variable and depth |
| `sensor_segments.csv` | 3 | first and last reading of every sensor |
| `sensor_swaps.csv` | 3 | target sensor changes, mean 30 days before and after |
| `target_flags_vs_soil_temp.csv` | 4 | target flag strings vs the station's own soil temperature |
| `missing_by_variable.csv` | 5 | missing rate per network and variable |
| `run_info.json` | record | settings, counts, headline numbers, Spark version, commit, runtime |
| `figures/*.png` | report | flags, good share by month, station days passing, missing by variable |

## Definitions
- Flag share = rows carrying the flag / all rows. Rows can carry several flags, so shares can sum past 100%.
- Hours = distinct clock hours with a reading (repeats and sub-hourly readings count once).
- A day passes with at least 20 hours (ceil of 0.8 x 24). Counted twice: any reading, and G only.
- Two denominators: the station's own first-to-last span, and the whole window (3,652 days).
- Missing has three levels: station never measures the variable; hours absent; reading present but null or not G.

## 1. Flags (TBD)

| Network | G | D01 | D02 | D03 | D09 | D10 | other |
|---|---:|---:|---:|---:|---:|---:|---:|
| SNOTEL | TBD | | | | | | |
| USCRN | TBD | | | | | | |

- Source: `flags_target_by_network.csv`. Figure: `flags_target.png`, `good_by_month.png`.
- Check: issue expects about 50% G in the old Colorado sample; design doc says about 65%.

## 2. Coverage (TBD)
- Source: `station_coverage.csv`. Figure: `station_days.png`.
- Report: median station % hours present; % of station-days passing on presence vs on G.
- The gap between those two is what the G-only rule costs.

## 3. Sensors at the same depth
- Checked on the raw Four Corners files (first and last timestamp per file, 5 cm soil moisture):

| Network | One file | Several, back to back | Several, overlapping |
|---|---:|---:|---:|
| SNOTEL | 12 | 205 | 0 |
| USCRN | 14 | 0 | 0 |

- They are replacements over time (Analog -> not-specified -> Digital), not duplicates.
- Proposed decision: **concatenate** per station and depth. No picking, no averaging.
- Still to confirm from Spark: `series_with_overlapping_sensors` in `run_info.json` should be 0.
- Still to check: `sensor_swaps.csv` column `jump` against `std_before`. Large jumps = step change at the swap. TBD.

## 4. Keep any non-G flags? (TBD)
- D01 / D02 / D03 = soil temp, air temp, modelled (GLDAS) soil temp below 0 C. D06-D10 = spikes, jumps, flat lines, plateaus.
- The design already drops frozen soil, so the fair number is G share among unfrozen hours:
  `target_pct_good_among_unfrozen` in `run_info.json`. TBD.
- Only candidate to keep: rows flagged `D03` alone while in-situ soil temp is at or above 0 C:
  `target_rows_d03_only_but_unfrozen`. TBD.
- Proposed rule: keep G only unless that count is a large share of the unfrozen rows.

## 5. Missing data per variable (TBD)
- Source: `missing_by_variable.csv`. Figure: `missing_by_variable.png`.
- Known already: precipitation exists only at the 14 USCRN stations (of 233).

## Run log

| Date | Dataset | Commit | Spark / master | Rows | Seconds | Output folder |
|---|---|---|---|---:|---:|---|
| TBD | Colorado | | | | | |
| TBD | Southwest | | | | | |

Fill from `run_info.json`.

## Limits
- Flags and coverage are counted on what the ingest kept. Rows outside the date window are not seen.
- `sensor_swaps.csv` compares 30-day means of G values only. A swap in winter can have no G days on one side.
- The soil temperature join uses the sensor near 5 cm. Stations without one show as `no_soil_temp`.
- Smoke test used 3 made-up stations over 10 days; counts matched hand calculations.
