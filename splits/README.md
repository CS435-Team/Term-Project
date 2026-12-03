# Splits (#8)

Made by `scripts/make_splits.py southwest-parquet` (seed 435).

- Stations: 70/15/15 train/val/test, grouped by network + Koppen-Geiger 2017 climate letter. Groups under 7 stations are pooled per network.
- Time: 2026-01-01 onward = test. 2025-12-25 to 12-31 = gap, dropped so 7-day lags can't cross.
- Counts: see counts_southwest.txt.

Rules for everyone using these splits:
1. Fit anything learned from data (scaling, filling missing values, model tuning) on train only.
2. Tune with val. Don't look at test until the final evaluation (#11).
3. Join on network + station (IDs are "NETWORK:station").
