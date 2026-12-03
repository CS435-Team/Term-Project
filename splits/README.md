# Splits (#8)

Made by `scripts/make_splits.py southwest-parquet` (seed 435).

- Stations: 70/15/15 train/val/test, grouped by network + Koppen-Geiger 2017 climate letter. Groups under 7 stations are pooled per network.
- Time: 2026-01-01 onward = test. 2025-12-25 to 12-31 = gap, dropped so 7-day lags can't cross.
- Counts: see counts_southwest.txt.

Rules for everyone using these splits:
1. Fit anything learned from data (scaling, filling missing values, model tuning) on train only.
2. Tune with val. Don't look at test until the final evaluation (#11).
3. Join on network + station (IDs are "NETWORK:station").

## Using the splits in your code

    from scripts.splits import add_split_labels, check_no_leak
    df = add_split_labels(df, "target_date")   # the day being PREDICTED
    check_no_leak(df, "target_date")

Always label by target date, not input date. A Dec 30 row predicting
Jan 6 is a 2026 target, so it must not be used for training.
Drop rows where time_group == "gap".

| Set                      | station_group | time_group |
|--------------------------|---------------|------------|
| Training                 | train         | train      |
| Tuning                   | val           | train      |
| Test: new places         | test          | train      |
| Test: future dates       | train         | test       |
| Test: new places + future| test          | test       |

## Notes
- BlackMesa and LynxPass (both train) have no ~5 cm soil readings, so
  usable stations are 161/35/35 before feature and time filtering.
  Assignments are kept as-is so the split stays fixed.
