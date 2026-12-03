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
