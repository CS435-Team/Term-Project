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
- Final station-day feature output and the full Southwest run remain pending.
