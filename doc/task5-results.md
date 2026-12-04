# Task 5: verified station-day outputs

## Confirmed cleaning policies
Sensor concatenation and G-only flags follow audit PR #27.
Amber confirmed the remaining rules in Teams on 2026-12-03:
- Keep G readings only; concatenate replacement sensors before daily aggregation.
- Reject overlapping sensor hours rather than choosing or averaging sensors.
- Soil target depth: 0.05 m with tolerance 0.001 m.
- Match temperature at the exact station, depth and UTC hour before normalizing depth.
- Exclude soil readings without usable matching temperature.
- Require at least one G temperature; any physically plausible matching temperature
  below 0 C excludes the hour, including non-G temperature evidence.
- Moisture bounds: 0–0.6 m3/m3; soil/air temperature: -60 to 60 C.
- Precipitation, snow depth and SWE must be finite and nonnegative.
- UTC days require at least 20 distinct valid hours per variable.
- Precipitation uses daily sum; other variables expose mean/min/max.
- No filling, lags, targets or split assignments are created by cleaning.

## Final runs
Both used Spark 4.1.1, local[2], 2 GiB driver memory, --sensor-policy concatenate.

| Region | Input under ~/cs435-project-ingest/ | Output under ~/cs435-project-daily/ | Seconds |
| --- | --- | --- | ---: |
| Colorado | 20261202T090854002242Z/measurements | 20261203T234010004956Z | 425.982 |
| Southwest | 20261202T182604024040Z/measurements | 20261203T235510532993Z | 1634.930 |

## Final funnel
Scoped counts include selected variables and target soil depth, not all raw ingest rows.
Daily long rows are station × variable × date; wide rows are station × date.
Colorado is contained in Southwest; do not add regional totals.

| Stage | Colorado | Southwest |
| --- | ---: | ---: |
| Scoped hourly readings | 19,921,216 | 89,081,959 |
| G only | 17,416,059 | 75,744,121 |
| Physical range | 17,416,059 | 75,744,121 |
| Frozen excluded | 903,621 | 2,856,736 |
| Missing/unusable temperature excluded | 30,677 | 77,379 |
| Retained hourly readings | 16,481,761 | 72,810,006 |
| Daily groups before coverage | 773,811 | 3,530,261 |
| Daily groups with >=20 hours | 635,696 | 2,821,367 |
| Wide station-days | 188,261 | 805,107 |
| Soil moisture station-days | 63,263 | 359,351 |

Frozen exclusions at this stage were soil-temperature rows; missing-temperature
exclusions were soil-moisture rows. Earlier G filtering already removed flagged rows.

## Verification and handoff
- All five synthetic cleaning test groups passed.
- Revised split tests from merged PR #26 passed, including negative tests.
- Both final runs passed overlap and conflicting same-sensor/hour checks.
- scripts/verify_daily_station.py passed on both saved outputs: uniqueness,
  dates, coverage, physical statistics, normalized depths and long/wide agreement.
- Mean-versus-min/max verification allows 1e-10 floating-point rounding tolerance.
- Moisture stations: Colorado 50 SNOTEL + 6 USCRN; Southwest 217 SNOTEL + 14 USCRN.
- daily_wide/ is the feature input, unique on network + station + date.
  Rows may contain weather without moisture; missing variables remain null.
  There is no complete calendar or imputation.
- daily_by_station/ contains per-variable statistics and valid-hour coverage.
- clean_hourly/ and run_summary/ retain cleaned hours and run metadata.
- Keep station assignments fixed. BlackMesa and LynxPass lack target-layer
  readings; Southwest usable station split remains 161/35/35 before further filtering.
- Sensor-swap jumps remain a report limitation; no correction was applied.
- Google Drive sharing, PR publication and issue #5 handoff remain pending.

## Historical separate-sensor checkpoints
The records below describe earlier provisional runs, not current policy.
Their saved outputs are unchanged.

# Task 5: Colorado daily cleaning checkpoint

## Run
- Input: ~/cs435-project-ingest/20261202T090854002242Z/measurements
- Output: ~/cs435-project-daily/20261203T052421429539Z
- Spark: local[2], 2 GiB driver memory
- Sensor policy: separate
- Runtime: 254.225 seconds
- Days use UTC and require at least 20 distinct valid hours.

## Funnel

Counts below cover the selected variables and target soil depth.
Daily counts are sensor-days, not unique station-days.

| Stage | Rows |
| --- | ---: |
| Scoped hourly readings | 19,921,216 |
| G flags only | 17,416,059 |
| Physical range checks | 17,416,059 |
| Unfrozen with usable soil temperature, or weather readings | 16,481,761 |
| Daily groups before coverage threshold | 773,933 |
| Daily groups with at least 20 valid hours | 635,604 |
| Retained soil moisture sensor-days | 63,232 |

The temperature checks excluded 903,621 frozen readings and
30,677 soil moisture readings without usable matching temperature.

## Verification
- Synthetic Spark tests passed.
- No duplicate daily keys or invalid coverage/date values found.
- Daily soil moisture passed range checks.
- Retained soil moisture represents 56 stations: 50 SNOTEL and 6 USCRN.
- BlackMesa and LynxPass have no target-layer soil readings in the
  ingested date window; their absence is not a cleaning failure.
- Boulder-14-W precipitation on 2025-10-12 summed to 0.8 across
  24 valid hours, matching the saved daily total.

## Pending audit decisions
- Sensor consolidation remains provisional. This run keeps sensors separate.
- Missing soil temperature excludes the affected soil readings.
- Physical bounds and temperature matching require audit review.
- Final station-day feature output remains pending; the provisional Southwest run is documented below.

## Southwest provisional run
- Input: ~/cs435-project-ingest/20261202T182604024040Z/measurements
- Output: ~/cs435-project-daily/20261203T090609479382Z
- Sensor policy: separate; same provisional rules as Colorado.
- Spark: local[2], 2 GiB driver memory.
- Runtime: 1110.645 seconds.

| Stage | Rows |
| --- | ---: |
| Scoped hourly readings | 89,081,959 |
| G flags only | 75,744,121 |
| Physical range checks | 75,744,121 |
| Unfrozen with usable soil temperature, or weather readings | 72,810,006 |
| Daily groups before coverage threshold | 3,530,555 |
| Daily groups with at least 20 valid hours | 2,821,127 |
| Retained soil moisture sensor-days | 359,245 |

Temperature checks excluded 2,856,736 frozen readings and
77,379 soil moisture readings without usable matching temperature.

Saved-output verification passed:
- Duplicate daily keys: 0.
- Invalid coverage/dates: 0.
- Invalid moisture ranges: 0.
- All daily variables have 20-24 valid hours.
- Daily soil moisture represents 231 stations: 217 SNOTEL and 14 USCRN.

The Southwest run is complete. Final sensor consolidation and station-day
feature output remain pending audit decisions.
