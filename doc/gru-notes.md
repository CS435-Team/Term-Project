# GRU forecaster: first results (Colorado)

Status: one region, one seed, horizons 1, 3 and 7 days. Sections below are the 1-day run unless they say otherwise; the three horizons are compared in "All three horizons".
One run per horizon. Scored against persistence on its own rows.
Not yet scored on shared rows with Huber and the forest, so the cross-model numbers below are a guide.

## Final model (tuned): no station attributes, MAE loss

Setting picked on validation by the sweep (section "Settings sweep"), then trained once with refit, seed 435. Everything else as in "What ran". Test groups looked at once, after the choice. GRU on its own rows; shared-row scoring on Spark still to come.

Skill vs persistence, 95% interval (untuned model in brackets):

| Group | 1 day | 3 days | 7 days |
| --- | --- | --- | --- |
| Validation | +33.2% [+27.2, +36.8] (+23.4) | +23.3% [+17.1, +27.2] (+13.9) | +12.8% [+7.3, +17.2] (+9.0) |
| Test: known stations, 2026 | +25.5% [+23.2, +27.8] (+23.3) | +18.5% [+16.0, +21.1] (+9.9) | +11.4% [+9.4, +13.4] (+8.4) |
| Test: new stations, before 2026 | +35.6% [+22.6, +43.6] (+27.4) | +27.9% [+17.8, +35.2] (+10.8) | +15.5% [+2.0, +23.9] (+9.2) |
| Test: new stations, 2026 | +28.2% [+19.1, +32.3] (+19.6) | +20.4% [+11.0, +25.8] (−1.2) | +7.8% [−21.3, +18.4] (−0.6) |

MAE, RMSE, R² and bias:

| Horizon | Group | Rows | GRU MAE | Pers. MAE | GRU RMSE | Pers. RMSE | GRU R² | Pers. R² | GRU bias |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 day | Validation | 8,254 | 0.0053 | 0.0080 | 0.0138 | 0.0150 | 0.980 | 0.976 | −0.0018 |
| 1 day | Known stations, 2026 | 5,131 | 0.0071 | 0.0096 | 0.0181 | 0.0191 | 0.971 | 0.968 | −0.0045 |
| 1 day | New stations, before 2026 | 7,693 | 0.0045 | 0.0070 | 0.0122 | 0.0135 | 0.988 | 0.985 | −0.0018 |
| 1 day | New stations, 2026 | 1,541 | 0.0049 | 0.0069 | 0.0151 | 0.0164 | 0.980 | 0.977 | −0.0030 |
| 3 days | Validation | 7,825 | 0.0158 | 0.0207 | 0.0315 | 0.0335 | 0.890 | 0.876 | −0.0062 |
| 3 days | Known stations, 2026 | 4,905 | 0.0191 | 0.0234 | 0.0385 | 0.0397 | 0.864 | 0.856 | −0.0115 |
| 3 days | New stations, before 2026 | 7,283 | 0.0130 | 0.0180 | 0.0269 | 0.0298 | 0.937 | 0.923 | −0.0046 |
| 3 days | New stations, 2026 | 1,476 | 0.0138 | 0.0173 | 0.0324 | 0.0347 | 0.908 | 0.894 | −0.0078 |
| 7 days | Validation | 7,628 | 0.0315 | 0.0361 | 0.0495 | 0.0537 | 0.721 | 0.673 | −0.0076 |
| 7 days | Known stations, 2026 | 4,718 | 0.0369 | 0.0417 | 0.0609 | 0.0624 | 0.651 | 0.634 | −0.0196 |
| 7 days | New stations, before 2026 | 7,059 | 0.0277 | 0.0328 | 0.0448 | 0.0492 | 0.819 | 0.782 | −0.0080 |
| 7 days | New stations, 2026 | 1,429 | 0.0289 | 0.0314 | 0.0520 | 0.0558 | 0.759 | 0.722 | −0.0120 |

![tuned, skill by horizon](../figures/gru/colorado_tuned/skill_by_horizon.png)

- MAE skill up in all 12 group-horizon cells. Biggest change at 3 days: roughly doubled.
- New stations in 2026 now has an interval clear of zero at 1 and 3 days. 7 days still crosses zero.
- The "lead is a 1-day effect" reading below was about the untuned model. Tuned, the GRU keeps a clear margin at 3 days too.
- Stations beating persistence: 56 of 62 (1 day), 55 of 61 (3 days), 55 of 61 (7 days). Untuned: 55, 51, 45.
- The price: MAE loss trades RMSE for MAE. RMSE and R² barely move, and at 7 days they are WORSE than the untuned model for known stations in 2026 (RMSE 0.0609 vs 0.0583, R² 0.651 vs 0.681).
- Dry bias is larger: −0.0196 at 7 days for known stations in 2026, half the MAE (untuned −0.012).
- Why: MAE loss aims at the median change. Soil dries slowly on most days and jumps up on a few wet ones, so the median change sits below the mean. The model predicts "keeps drying", wins on ordinary days, and misses the wetting jumps by more.
- For the report: say which metric the model was tuned for. On MAE it is the best model here; on RMSE at 7 days the Huber-loss GRU is better.
- Tables: `results/colorado/gru_tuned/`. Figures: `figures/gru/colorado_tuned/`.

## Final comparison on shared rows (scored on Spark)

`MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate`: `scripts/evaluate.py` over baselines, forest and tuned GRU, only rows every model predicted. Tables in `results/<region>/mvp/eval/`, figures in `figures/mvp/<region>/eval/`. Scoring took 43 s (Colorado) and 31 s (Four Corners).

Skill vs persistence (% lower MAE), 95% interval from resampling stations. Known stations in 2026:

| Model | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| linear | 9.9 | 4.6 | 3.6 | 9.2 | 6.0 | 4.3 |
| Huber | 13.2 | 9.5 | 6.9 | 11.7 | 8.6 | 4.2 |
| random forest | 9.1 | 4.7 | 3.4 | 10.8 | 8.5 | 6.4 |
| GRU (tuned) | 25.8 [23.4, 28.2] | 18.6 [15.7, 21.6] | 10.6 [8.5, 12.7] | 30.4 [29.1, 31.7] | 22.6 [21.3, 23.8] | 11.1 [9.8, 12.4] |

New stations in 2026:

| Model | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| linear | −1.1 | −6.9 | −8.8 | 3.2 | −1.7 | −2.5 |
| Huber | 1.4 | −3.1 | −4.7 | 7.0 | 3.2 | 0.6 |
| random forest | 0.7 | −8.7 | −14.3 | 5.8 | 1.2 | −0.4 |
| GRU (tuned) | 30.0 [22.6, 34.4] | 21.8 [14.1, 27.4] | 8.9 [−20.0, 19.3] | 29.9 [22.5, 34.9] | 22.7 [18.4, 25.9] | 12.8 [7.8, 16.4] |

MAE / RMSE / R², known stations in 2026:

| Region | Model | MAE 1 d | MAE 3 d | MAE 7 d | RMSE 1 d | RMSE 3 d | RMSE 7 d | R² 1 d | R² 3 d | R² 7 d |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CO | persistence | 0.0096 | 0.0234 | 0.0412 | 0.0191 | 0.0397 | 0.0618 | 0.965 | 0.847 | 0.627 |
| CO | Huber | 0.0083 | 0.0211 | 0.0383 | 0.0188 | 0.0395 | 0.0610 | 0.966 | 0.848 | 0.637 |
| CO | random forest | 0.0087 | 0.0223 | 0.0397 | 0.0186 | 0.0384 | 0.0577 | 0.967 | 0.857 | 0.675 |
| CO | GRU (tuned) | 0.0071 | 0.0190 | 0.0368 | 0.0182 | 0.0385 | 0.0609 | 0.969 | 0.856 | 0.638 |
| FC | persistence | 0.0108 | 0.0258 | 0.0430 | 0.0223 | 0.0430 | 0.0636 | 0.954 | 0.825 | 0.614 |
| FC | Huber | 0.0095 | 0.0236 | 0.0412 | 0.0222 | 0.0433 | 0.0634 | 0.954 | 0.822 | 0.617 |
| FC | random forest | 0.0096 | 0.0236 | 0.0402 | 0.0218 | 0.0414 | 0.0590 | 0.956 | 0.838 | 0.668 |
| FC | GRU (tuned) | 0.0075 | 0.0199 | 0.0382 | 0.0201 | 0.0418 | 0.0629 | 0.963 | 0.835 | 0.623 |

- GRU has the lowest MAE in every group, horizon and region; about 2 to 3 times the skill of the best Spark model at 1 and 3 days.
- Known stations: every GRU interval clears zero and clears the other models' intervals at 1 and 3 days.
- New stations in 2026: GRU is the only model with skill that holds. One exception: Colorado 7 days, +8.9% [−20.0, 19.3], 10 stations, not distinguishable from persistence. Four Corners (35 stations) is clear at all three.
- RMSE / R² tell a different story at 7 days: the forest is best (R² 0.675 / 0.668), then linear, with the GRU near persistence. Expected from the MAE loss: it gives up the big errors. At 1 day the GRU is best on all three measures.
- Shared rows are the forest's rows (GRU predicts ~7% more). GRU skill moved by under a point from its own-row values below.
- Climatology is in the tables too (skill −50 to −1250%); left out here.

## Six variants on the test groups, both regions

The sweep's top five plus the untuned model, each trained once with refit (seed 435). Ranked on Colorado's validation stations only; nothing was chosen from this table. Known stations in 2026, GRU on its own rows.

Skill vs persistence (% lower MAE):

| Variant | Loss | Attributes | Dropout | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| untuned | Huber | yes | 0 | 23.3 | 9.9 | 8.4 | 28.1 | 19.0 | 9.7 |
| mae | MAE | yes | 0 | 24.4 | 18.5 | 11.5 | 29.6 | 22.9 | 11.1 |
| nostatic | Huber | no | 0 | 25.1 | 15.1 | 8.0 | 27.9 | 19.5 | 11.6 |
| nostatic_dropout | Huber | no | 0.2 | 23.9 | 15.5 | 8.3 | 27.2 | 19.0 | 9.9 |
| tuned (chosen) | MAE | no | 0 | 25.5 | 18.5 | 11.4 | 29.8 | 22.3 | 11.3 |
| tuned_dropout | MAE | no | 0.2 | 25.2 | 18.9 | 10.5 | 29.3 | 22.5 | 11.4 |

RMSE and bias at 7 days, same group:

| Variant | CO RMSE | CO R² | CO bias | FC RMSE | FC R² | FC bias |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| untuned | 0.0582 | 0.681 | −0.0117 | 0.0600 | 0.666 | −0.0143 |
| mae | 0.0598 | 0.664 | −0.0157 | 0.0624 | 0.639 | −0.0213 |
| nostatic | 0.0598 | 0.664 | −0.0153 | 0.0594 | 0.673 | −0.0163 |
| nostatic_dropout | 0.0588 | 0.675 | −0.0116 | 0.0604 | 0.662 | −0.0132 |
| tuned (chosen) | 0.0609 | 0.651 | −0.0196 | 0.0625 | 0.637 | −0.0235 |
| tuned_dropout | 0.0606 | 0.654 | −0.0173 | 0.0622 | 0.641 | −0.0216 |

![Colorado variants](../figures/gru/colorado_variants/variants_skill.png)
![Four Corners variants](../figures/gru/four_corners_variants/variants_skill.png)

- The chosen model is best or tied for best on MAE skill in both regions. The validation pick held up on test.
- MAE loss is the change that transfers. It adds 1 to 9 points of skill in both regions, most at 3 days.
- Dropping station attributes helps on Colorado (33 training stations) and does nothing on Four Corners (163). Read: attributes hurt when there are too few stations to learn them from, not in general.
- Dropout 0.2 on top: no consistent effect anywhere.
- The loss trade-off is confirmed in both regions. MAE-loss variants have the worst RMSE and R² at 7 days and the largest dry bias; Huber-loss variants keep bias near the untuned model's.
- So: tuned for MAE, report MAE; for RMSE at 7 days the Huber-loss models are better.
- More stations beat tuning: Four Corners untuned (28.1 / 19.0 / 9.7) is ahead of Colorado tuned (25.5 / 18.5 / 11.4) at 1 and 3 days.
- One seed each. Gaps under about a point between neighbours mean nothing.
- All groups, RMSE, R², bias and intervals: `results/<region>/gru_variants/variants.csv`.

## Sensitivity analysis (Colorado sweep)

- Tables: `results/colorado/gru_sweep/sensitivity.md` (report-ready), `sensitivity.csv`, `sensitivity_runs.csv`.
- Figures in `figures/gru/colorado_sweep/`: `sensitivity_settings` (change vs baseline, every seed), `sensitivity_epochs` (epoch kept), `sensitivity_curves` (validation error per epoch, baseline vs chosen).
- Made by `pipeline/rnn/jobs/sensitivity.py`. Validation only.

![sensitivity](../figures/gru/colorado_sweep/sensitivity_settings.png)
![curves](../figures/gru/colorado_sweep/sensitivity_curves.png)

## Four Corners (untuned model, 233 stations)

Same code and default settings as Colorado's untuned model (Huber loss, with station attributes). Nothing was tuned on this region. 201,488 training samples at 1 day, about six times Colorado's. GRU on its own rows.

Skill vs persistence, 95% interval:

| Group | Stations | 1 day | 3 days | 7 days |
| --- | ---: | --- | --- | --- |
| Validation | 35 | +33.0% [+29.7, +35.6] | +25.4% [+21.5, +28.3] | +13.9% [+7.1, +18.5] |
| Test: known stations, 2026 | 153 to 155 | +28.1% [+26.7, +29.4] | +19.0% [+17.7, +20.2] | +9.7% [+8.2, +11.1] |
| Test: new stations, before 2026 | 35 | +33.5% [+30.5, +36.2] | +25.1% [+22.3, +27.5] | +17.8% [+14.9, +20.4] |
| Test: new stations, 2026 | 35 | +27.9% [+21.8, +32.7] | +17.1% [+11.8, +20.9] | +7.5% [+1.3, +11.8] |

| Horizon | Group | Rows | GRU MAE | Pers. MAE | GRU RMSE | Pers. RMSE | GRU R² | Pers. R² | GRU bias |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 day | Validation | 41,903 | 0.0046 | 0.0068 | 0.0130 | 0.0150 | 0.985 | 0.979 | −0.0014 |
| 1 day | Known stations, 2026 | 28,666 | 0.0077 | 0.0107 | 0.0196 | 0.0220 | 0.966 | 0.957 | −0.0038 |
| 1 day | New stations, before 2026 | 38,320 | 0.0052 | 0.0079 | 0.0154 | 0.0175 | 0.981 | 0.976 | −0.0019 |
| 1 day | New stations, 2026 | 6,330 | 0.0072 | 0.0099 | 0.0185 | 0.0211 | 0.974 | 0.966 | −0.0034 |
| 3 days | Validation | 39,651 | 0.0133 | 0.0179 | 0.0290 | 0.0322 | 0.919 | 0.900 | −0.0051 |
| 3 days | Known stations, 2026 | 27,200 | 0.0207 | 0.0255 | 0.0399 | 0.0426 | 0.854 | 0.834 | −0.0085 |
| 3 days | New stations, before 2026 | 36,334 | 0.0151 | 0.0202 | 0.0319 | 0.0359 | 0.916 | 0.893 | −0.0039 |
| 3 days | New stations, 2026 | 6,000 | 0.0195 | 0.0235 | 0.0378 | 0.0407 | 0.889 | 0.871 | −0.0074 |
| 7 days | Validation | 38,774 | 0.0276 | 0.0321 | 0.0437 | 0.0504 | 0.812 | 0.749 | −0.0049 |
| 7 days | Known stations, 2026 | 26,160 | 0.0387 | 0.0428 | 0.0600 | 0.0635 | 0.666 | 0.626 | −0.0143 |
| 7 days | New stations, before 2026 | 35,415 | 0.0299 | 0.0364 | 0.0485 | 0.0564 | 0.800 | 0.729 | −0.0049 |
| 7 days | New stations, 2026 | 5,793 | 0.0356 | 0.0385 | 0.0556 | 0.0596 | 0.753 | 0.717 | −0.0112 |

![Four Corners, skill by horizon](../figures/gru/four_corners/skill_by_horizon.png)

- Every interval clears zero, including new stations in 2026 at 7 days. Colorado's 10 stations could not settle that group.
- Untuned here is about as good as tuned on Colorado. More data did what tuning did there.
- Overfits later: kept epoch 19, 15, 8 (Colorado untuned: 16, 2, 7).
- Same dry bias, growing with the horizon: −0.004, −0.009, −0.014 for known stations in 2026.
- RMSE and R² improve at every horizon and group.
- For scale, mvp Spark models on known stations in 2026 at 1 day (their own rows): Huber about +11.7%, forest +10.9%.
- Not done: tuned variants on this region, shared-row scoring on Spark.
- Tables: `results/four_corners/gru/`. Figures: `figures/gru/four_corners/`.

Everything below this section is Colorado's untuned model (Huber loss, with station attributes), kept as the reference.

## What ran

- Data: Colorado, SNOTEL + USCRN, 2016-12-01 to 2026-11-30. Daily table from the mvp pipeline (`pipeline/jobs/preprocess.py`), exported as one Parquet file (`pipeline/rnn/jobs/export.py`).
- Model: 1-layer GRU, 64 hidden units, reads the 30 days up to the day before the target. Last hidden state + 6 station attributes go through a small head.
- Per-day inputs (14): 6 scaled readings (soil moisture, soil temp, air temp, rain, snow depth, snow water), 6 "missing" flags, day of year as sin/cos.
- Output: the CHANGE in soil moisture from the newest known day. Prediction = that day's value + predicted change. Same idea as the forest's delta target.
- Loss: Huber on the change divided by its training spread (0.0176 m³/m³).
- Split: same station split and time split as every other model. Target day decides the time group.
- Protocol: fit on training stations, keep the epoch with the lowest validation MAE (16 of 22), then refit on training + validation for 16 epochs. Validation predictions from the first model, test predictions from the refit.
- Cost: about 0.1 s per epoch on one GPU. 32,664 training samples, 8,254 validation.

## Result: skill vs persistence

Persistence = moisture 1 day earlier, on the same rows. Intervals: 95%, resampling whole stations, 2000 draws.

| Group | Stations | Rows | GRU MAE | Persistence MAE | Skill | 95% interval |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Validation (new stations, before 2026) | 9 | 8,254 | 0.00612 | 0.00799 | +23.4% | [+15.3, +28.5] |
| Test: known stations, 2026 | 33 | 5,131 | 0.00735 | 0.00957 | +23.3% | [+21.0, +25.4] |
| Test: new stations, before 2026 | 10 | 7,693 | 0.00506 | 0.00697 | +27.4% | [+15.1, +34.3] |
| Test: new stations, 2026 | 10 | 1,541 | 0.00550 | 0.00685 | +19.6% | [−4.1, +27.6] |

- Beats persistence clearly in three of four groups.
- Hardest group (new stations, 2026): point estimate is good, interval still crosses zero. 10 stations is too few to say.
- RMSE improves less than MAE: 6 to 10% lower. Gains are on ordinary days more than on big jumps. Full RMSE and R² table below.
- Bias is slightly negative everywhere (−0.0007 to −0.0034): the GRU leans dry.

![skill by group](../figures/gru/colorado/h1_skill_by_group.png)

## All three horizons

Same model and settings at each horizon; only the forecast distance changes. GRU on its own rows, skill vs persistence, 95% interval.

| Group | 1 day | 3 days | 7 days |
| --- | --- | --- | --- |
| Validation | +23.4% [+15.3, +28.5] | +13.9% [+10.2, +16.7] | +9.0% [+2.5, +12.1] |
| Test: known stations, 2026 | +23.3% [+21.0, +25.4] | +9.9% [+7.2, +12.5] | +8.4% [+5.4, +11.0] |
| Test: new stations, before 2026 | +27.4% [+15.1, +34.3] | +10.8% [−0.1, +17.9] | +9.2% [−0.9, +17.8] |
| Test: new stations, 2026 | +19.6% [−4.1, +27.6] | −1.2% [−38.5, +11.2] | −0.6% [−37.3, +12.8] |

Huber from the team-code run, for reference (its own shared rows):

| Group | 1 day | 3 days | 7 days |
| --- | --- | --- | --- |
| Validation | +17.9% | +12.1% | +7.6% |
| Test: known stations, 2026 | +12.5% | +9.1% | +6.2% |
| Test: new stations, before 2026 | +15.6% | +11.5% | +8.7% |
| Test: new stations, 2026 | +0.6% | −3.5% | −5.7% |

![skill by horizon](../figures/gru/colorado/skill_by_horizon.png)

- Skill falls with the horizon, as it does for every model. That was the leakage check on the 1-day result, and it passes.
- The GRU's lead is a 1-day effect. At 3 and 7 days it lands on top of Huber: within a point or two, intervals overlapping everywhere.
- Reading: the 30-day window helps with what happens tomorrow (yesterday's rain, the current drying rate). Three or seven days out, the weather in between decides, and no model here sees it.
- Still ahead of the forest and linear at 3 and 7 days, which drop to about zero for new stations.
- New stations in 2026: no skill at 3 or 7 days for any model. 10 stations, intervals 40 to 50 points wide.
- Stations where the GRU beats persistence: 55 of 62 at 1 day, 51 of 61 at 3 days, 45 of 61 at 7 days.
- Dry bias grows with the horizon for known stations in 2026: −0.003, −0.007, −0.012. At 7 days that is a third of the MAE. Worth checking whether 2026 was wetter than the training years.

Training behaviour at longer horizons:

| Horizon | Epochs run | Epoch kept | Validation MAE at epoch 1 | Kept |
| --- | ---: | ---: | ---: | ---: |
| 1 day | 22 | 16 | 0.00676 | 0.00612 |
| 3 days | 8 | 2 | 0.01840 | 0.01778 |
| 7 days | 13 | 7 | 0.03317 | 0.03288 |

- At 3 and 7 days the model is as good as it gets after one or two epochs, then validation error drifts up while training loss keeps falling: it overfits almost immediately.
- The kept epoch is close to a coin flip among noisy values (3 days: 0.0178 to 0.0188 across 8 epochs).
- So the longer horizons are where regularization (dropout, weight decay, a smaller learning rate) could matter. The 1-day model has less to gain.

## RMSE and R² (untuned models)

R² = 1 − (sum of squared errors) / (sum of squared distances of the truth from its mean over the same rows). Same definition as `scripts/evaluate.py`. GRU on its own rows.

| Horizon | Group | Rows | GRU RMSE | Persistence RMSE | GRU R² | Persistence R² |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 day | Validation | 8,254 | 0.0140 | 0.0150 | 0.979 | 0.976 |
| 1 day | Test: known stations, 2026 | 5,131 | 0.0176 | 0.0191 | 0.972 | 0.968 |
| 1 day | Test: new stations, before 2026 | 7,693 | 0.0121 | 0.0135 | 0.988 | 0.985 |
| 1 day | Test: new stations, 2026 | 1,541 | 0.0150 | 0.0164 | 0.980 | 0.977 |
| 3 days | Validation | 7,825 | 0.0319 | 0.0335 | 0.887 | 0.876 |
| 3 days | Test: known stations, 2026 | 4,905 | 0.0386 | 0.0397 | 0.863 | 0.856 |
| 3 days | Test: new stations, before 2026 | 7,283 | 0.0277 | 0.0298 | 0.934 | 0.923 |
| 3 days | Test: new stations, 2026 | 1,476 | 0.0331 | 0.0347 | 0.903 | 0.894 |
| 7 days | Validation | 7,628 | 0.0490 | 0.0537 | 0.727 | 0.673 |
| 7 days | Test: known stations, 2026 | 4,718 | 0.0583 | 0.0624 | 0.681 | 0.634 |
| 7 days | Test: new stations, before 2026 | 7,059 | 0.0432 | 0.0492 | 0.831 | 0.782 |
| 7 days | Test: new stations, 2026 | 1,429 | 0.0498 | 0.0558 | 0.779 | 0.722 |

- R² flatters everything at 1 day. Persistence alone is 0.97 to 0.98: most of the variance is between stations and seasons, and "same as yesterday" already has that. Models differ in the third decimal.
- So at 1 day, skill vs persistence is the number to lead with. R² is there for completeness.
- R² separates models at 7 days: GRU 5 to 6 points above persistence in every group.
- New stations in 2026, 3 and 7 days: no MAE skill, but RMSE is lower (7 days: 0.0498 vs 0.0558, about 11%). About as good on ordinary days, better on the large misses. Finer than "no skill".
- Opposite pattern at 1 day: MAE improves 20 to 27%, RMSE only 6 to 10%. Gains there are on ordinary days.
- Scale check, team-run Huber on known stations in 2026 (its own rows): R² 0.964, 0.842, 0.626.
- No intervals on RMSE or R² yet. Cross-model RMSE and R² on shared rows come from the Spark `evaluate` step.

## Settings sweep (validation only)

10 settings × 3 seeds per horizon, no refit, no test predictions. Mean validation MAE, skill vs persistence in brackets.

| Setting | 1 day | 3 days | 7 days |
| --- | --- | --- | --- |
| baseline | 0.00641 (+19.7%) | 0.01774 (+14.2%) | 0.03320 (+8.1%) |
| no station attributes | 0.00574 (+28.1%) | 0.01724 (+16.6%) | 0.03242 (+10.3%) |
| no attributes + dropout 0.2 | 0.00566 (+29.2%) | 0.01717 (+16.9%) | 0.03281 (+9.2%) |
| MAE loss | 0.00592 (+25.8%) | 0.01677 (+18.9%) | 0.03204 (+11.3%) |
| dropout 0.2 | 0.00611 | 0.01758 | 0.03286 |
| dropout 0.4 | 0.00585 | 0.01758 | 0.03305 |
| hidden 128 + dropout 0.3 | 0.00579 | 0.01743 | 0.03368 |
| 60-day window | 0.00630 | 0.01771 | 0.03295 |
| weight decay 0.001 | 0.00639 | 0.01775 | 0.03316 |
| weight decay 0.01 | 0.00641 | 0.01793 | 0.03315 |

- Baseline seed spread: about 0.0002 (1 day), 0.0001 (3 days), 0.0003 (7 days).
- Dropping station attributes: biggest single win at 1 day, about 10% lower MAE, every seed. With dropout 0.2 the three seeds agree to 0.00001.
- Fits the init bug above and Connor's forest ablation: attributes identify the station, and that does not transfer to new ones.
- MAE loss: best at 3 and 7 days, every seed beats every baseline seed.
- Weight decay and a 60-day window: nothing, inside the seed spread.
- The run reported above is the lucky seed at 1 day. Baseline seeds: 0.00612, 0.00651, 0.00661. Typical validation skill is about +20%, not +23.4%.
- Best of ten on 9 validation stations is a flattering pick. Test groups decide.
- Next: the two winners together (round 2 of the sweep), then one tuned setting for all horizons, trained with refit.

## Against the other models at 1 day (different rows, read with care)

Other models: team-code run on our cluster (`results/colorado/rerun/eval/test_metrics.csv`), scored on the rows all five of those models share. The GRU is on its own rows.

| Group | GRU | Huber | Forest (strict) | Linear |
| --- | ---: | ---: | ---: | ---: |
| Validation | +23.4% | +17.9% | +7.6% | +10.4% |
| Test: known stations, 2026 | +23.3% | +12.5% | +9.4% | +9.2% |
| Test: new stations, before 2026 | +27.4% | +15.6% | +12.7% | +10.8% |
| Test: new stations, 2026 | +19.6% | +0.6% | −0.8% | −1.7% |

- GRU's skill is roughly double Huber's on the test groups.
- Persistence MAE is nearly the same on both row sets (0.00957 vs 0.00961 for known stations, 2026), so the rows are of similar difficulty. Still not the same rows.
- Known stations, 2026: the intervals do not overlap (GRU [21.0, 25.4], Huber [10.3, 14.5]).
- A gap this size needs the shared-row scoring before it goes in the report as a finding.

## By season (1 day)

| Group | Season | Stations | Rows | Skill | 95% interval |
| --- | --- | ---: | ---: | ---: | --- |
| Validation | MAM | 9 | 959 | +30.3% | [+14.6, +36.6] |
| Validation | JJA | 9 | 5,179 | +23.4% | [+16.5, +28.1] |
| Validation | SON | 9 | 2,090 | +19.4% | [−1.2, +28.5] |
| Validation | DJF | 5 | 26 | −55.8% | too few rows |
| Known stations, 2026 | MAM | 33 | 796 | +28.8% | [+21.8, +34.6] |
| Known stations, 2026 | JJA | 32 | 2,861 | +27.8% | [+25.2, +30.5] |
| Known stations, 2026 | SON | 32 | 1,444 | +15.5% | [+11.6, +19.3] |
| Known stations, 2026 | DJF | 5 | 30 | +17.1% | [−9.5, +25.2] |
| New stations, before 2026 | MAM | 10 | 658 | +29.5% | [−17.9, +46.1] |
| New stations, before 2026 | JJA | 10 | 4,909 | +28.9% | [+18.4, +35.1] |
| New stations, before 2026 | SON | 10 | 2,122 | +22.2% | [+3.4, +32.6] |
| New stations, before 2026 | DJF | 2 | 4 | n/a | 4 rows |
| New stations, 2026 | MAM | 8 | 217 | +15.8% | [−39.4, +38.8] |
| New stations, 2026 | JJA | 10 | 822 | +24.8% | [+1.3, +32.9] |
| New stations, 2026 | SON | 10 | 502 | +14.6% | [−7.5, +22.5] |

- Best in spring and summer (snowmelt, then summer drying and storms). Weakest in autumn.
- Winter is nearly empty: frozen hours are removed in cleaning, so a few dozen rows at most. Nothing to conclude there.

## By station

![each station's error](../figures/gru/colorado/h1_by_station.png)

- GRU better than persistence at 55 of 62 station-group pairs: 8 of 9 validation, 31 of 33 known stations, 9 of 10 and 7 of 10 new stations.
- Where it loses, persistence error is already tiny: LilyPond (0.0005) and WolfCreekSummit (0.0009) barely change day to day, and any learned change adds noise. A "predict no change when the series is flat" behaviour would fix these.
- The gain grows with how variable the station is: points sit further below the line on the right.

## Training curve

![training curve](../figures/gru/colorado/h1_training_curve.png)

- Below persistence from the first epoch. Validation MAE flattens near 0.0062 after epoch 9; training loss keeps falling.
- Epoch-to-epoch wobble is about 0.0001, so the kept value (0.00612) is slightly flattering. Test groups are the cleaner number.

## A bug worth recording

- First run: validation MAE 0.0229, three times worse than persistence, while training loss looked fine.
- Cause: scale. A day's change is about 0.01. Random starting weights give outputs around 0.03 for any input. Training fixes that at the training stations, but a new station's attributes land elsewhere and keep the random offset.
- Fix: the last layer starts at zero (an untrained model IS persistence, for any station), and the target is divided by its training spread.
- After: 0.00612. Same data, same architecture.
- Lesson for the report: with a delta target, initialization has to be at the delta's scale. New-station evaluation is what exposed it; a split by time only would have hidden it.

## Why the GRU might be this much better (hypotheses, not shown)

- It sees every day of the last 30, the other models see lags 1, 3 and 7. Yesterday's change correlates 0.19 with today's on training rows: real, small, and not enough alone.
- It sees where today's moisture sits in the station's own recent range. Drying rate depends on that, and it is the kind of thing that transfers to a station never seen.
- It sees the full rain and snow sequence, not 1/3/7-day totals.
- The forest it is compared with is shallow (best depth 5, the grid's edge), so it may be an easy mark.
- Check: add a lag-2 moisture feature and a 30-day min/max to the Huber model. If most of the gap closes, the window is the story, not the network.

## Checks done

- Window ends the day before the target for the 1-day model (days t−30 … t−1). No target-day value enters the inputs.
- Normalization from training stations before the gap week only.
- Refit model trained only on days before 2025-12-25; all 2026 rows are untouched until prediction.
- Predictions finite for all 22,619 rows; every row has its anchor day.

## Not done yet

- Shared-row scoring with the mvp baselines and forest (needs the GRU predictions back on HDFS).
- Four Corners (233 stations): tighter intervals, especially for new stations in 2026.

## Reproduce

- Tables: `results/colorado/gru/h<H>_by_group.csv`, `h<H>_by_season.csv`, `h<H>_by_station.csv`, `by_group_all_horizons.csv`
- Figures: `figures/gru/colorado/` (.png and .svg)
- Both written by `pipeline/rnn/jobs/report.py` from the run folder and the export; needs pandas, pyarrow, matplotlib. No Spark, no GPU.
