# GRU forecaster: results

Two regions (Colorado 58 stations, Four Corners 233), horizons 1, 3 and 7 days. One setting chosen on Colorado's validation stations, used unchanged on both regions. Timings and the Spark models' grids: `doc/mvp-notes.md`.

## Model

- Data: SNOTEL + USCRN, 2016-12-01 to 2026-11-30. Daily table from `pipeline/jobs/preprocess.py`, exported by `pipeline/rnn/jobs/export.py`.
- 1-layer GRU, 64 hidden units, reads the 30 days up to the day before the target, then a small head.
- Per-day inputs (14): 6 scaled readings (soil moisture, soil temp, air temp, rain, snow depth, snow water), 6 "missing" flags, day of year as sin/cos.
- Output: the CHANGE in soil moisture from the newest known day, divided by its training spread. Prediction = that day's value + predicted change.
- Chosen setting: MAE loss, no station attributes. Default ("untuned"): Huber loss, 6 station attributes into the head.
- Split: same station and time split as every other model. Target day decides the time group.
- Protocol: fit on training stations, keep the epoch with the lowest validation MAE, refit on training + validation for that many epochs. Validation predictions from the first model, test predictions from the refit.
- Skill = % lower MAE than persistence on the same rows. Intervals: 95%, resampling whole stations, 2000 draws.

## Final comparison on shared rows (scored on Spark)

`MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate`: `scripts/evaluate.py` over baselines, forest and tuned GRU, only rows every model predicted. Tables in `results/<region>/mvp/eval/`; both regions in one figure: `figures/mvp/models_skill_by_horizon` (per region, from the team's script: `figures/mvp/<region>/eval/`). Scoring took 43 s (Colorado) and 31 s (Four Corners).

Skill vs persistence (% lower MAE), 95% interval from resampling stations. Known stations in 2026:

| Model | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| linear | 9.9 | 4.6 | 3.6 | 9.2 | 6.0 | 4.3 |
| Huber | 13.2 | 9.5 | 6.9 | 11.7 | 8.6 | 4.2 |
| random forest | 9.1 | 4.7 | 3.4 | 10.8 | 8.5 | 6.4 |
| GRU (tuned) | 25.8 [23.4, 28.2] | 18.6 [15.7, 21.6] | 10.6 [8.5, 12.7] | 30.4 [29.1, 31.7] | 22.6 [21.3, 23.8] | 11.1 [9.8, 12.4] |

![all models, both regions](../figures/mvp/models_skill_by_horizon.png)

MAE, RMSE and R² side by side, each against persistence on the same rows (values: `figures/mvp/models_metrics.md`):

![MAE, RMSE, R², known stations 2026](../figures/mvp/models_mae_rmse_r2_known_stations_2026.png)
![MAE, RMSE, R², new stations 2026](../figures/mvp/models_mae_rmse_r2_new_stations_2026.png)

- The three metrics rank the models differently. GRU: best MAE at every horizon in both regions.
- 7 days, known stations: forest and linear lead on RMSE (CO 6.7% and 5.5% better than persistence, GRU 1.5%) and on R² (CO +4.8 and +4.0 points, GRU +1.1). Same order in Four Corners.
- 1 day: GRU also leads on RMSE (CO 4.6%, FC 9.8%).
- Reading: the MAE-loss GRU is closest on the typical day and misses the large changes; RMSE and R² weigh those more.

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
- Shared rows are the forest's rows (GRU predicts ~7% more). GRU skill is within a point of its own-row values.
- Climatology is in the tables too (skill −50 to −1250%); left out here.

## Chosen model on its own rows

Skill vs persistence, 95% interval:

| Region | Group | 1 day | 3 days | 7 days |
| --- | --- | --- | --- | --- |
| CO | Validation | +33.2% [+27.2, +36.8] | +23.3% [+17.1, +27.2] | +12.8% [+7.3, +17.2] |
| CO | Known stations, 2026 | +25.5% [+23.2, +27.8] | +18.5% [+16.0, +21.1] | +11.4% [+9.4, +13.4] |
| CO | New stations, before 2026 | +35.6% [+22.6, +43.6] | +27.9% [+17.8, +35.2] | +15.5% [+2.0, +23.9] |
| CO | New stations, 2026 | +28.2% [+19.1, +32.3] | +20.4% [+11.0, +25.8] | +7.8% [−21.3, +18.4] |
| FC | Validation | +38.1% [+35.6, +40.3] | +32.1% [+29.8, +34.2] | +22.8% [+19.7, +25.6] |
| FC | Known stations, 2026 | +29.8% [+28.6, +31.1] | +22.3% [+21.2, +23.5] | +11.3% [+10.0, +12.6] |
| FC | New stations, before 2026 | +37.0% [+33.9, +39.9] | +31.4% [+28.6, +34.0] | +22.9% [+20.5, +25.2] |
| FC | New stations, 2026 | +29.4% [+22.5, +34.4] | +22.1% [+17.7, +25.5] | +12.2% [+6.8, +15.9] |

![Colorado](../figures/gru/colorado_tuned/skill_by_horizon.png)
![Four Corners](../figures/gru/four_corners_tuned/skill_by_horizon.png)

- Every interval clears zero except Colorado's new stations in 2026 at 7 days (10 stations).
- Skill falls with the horizon in every group, as it should: also the leakage check.
- Colorado stations beating persistence: 56 of 62 (1 day), 55 of 61 (3 and 7 days).
- Dry bias grows with the horizon: −0.0045, −0.0115, −0.0196 for Colorado's known stations in 2026. At 7 days that is half the MAE.
- Why: MAE loss aims at the median change. Soil dries slowly on most days and jumps up on a few wet ones, so the median sits below the mean. The model predicts "keeps drying", wins on ordinary days, misses the wetting jumps by more.
- R² flatters everything at 1 day: persistence alone is 0.97 to 0.98. Lead with skill; R² separates models at 7 days.
- Per group, season and station, with RMSE, R² and bias: `results/<region>/gru_tuned/`. Figures: `figures/gru/<region>_tuned/`.

## Sensitivity analysis (Colorado sweep)

12 settings × 3 seeds × 3 horizons, validation stations only, no refit, no test predictions. Mean validation MAE ± seed spread, change vs the default. **Bold** = gap larger than twice the seed spread. Default: Huber loss, station attributes, no dropout, 64 hidden units, 30-day window, no weight decay.

| Setting | What it changes | 1 day | 3 days | 7 days |
| --- | --- | --- | --- | --- |
| `no_static_mae` | MAE loss, no station attributes | **0.00532 ± 0.00002 (-17.0%)** | **0.01593 ± 0.00010 (-10.2%)** | **0.03131 ± 0.00032 (-5.7%)** |
| `no_static_mae_dropout02` | MAE loss, dropout 0.2, no station attributes | **0.00534 ± 0.00003 (-16.7%)** | **0.01602 ± 0.00010 (-9.7%)** | **0.03156 ± 0.00009 (-4.9%)** |
| `no_static_dropout02` | dropout 0.2, no station attributes | **0.00566 ± 0.00001 (-11.8%)** | **0.01717 ± 0.00012 (-3.2%)** | 0.03281 ± 0.00028 (-1.2%) |
| `mae_loss` | MAE loss | 0.00592 ± 0.00017 (-7.6%) | **0.01677 ± 0.00028 (-5.5%)** | **0.03204 ± 0.00006 (-3.5%)** |
| `no_static` | no station attributes | **0.00574 ± 0.00011 (-10.5%)** | 0.01724 ± 0.00040 (-2.8%) | **0.03242 ± 0.00034 (-2.4%)** |
| `baseline` | Huber loss, station attributes, no dropout (default) | 0.00641 ± 0.00026 | 0.01774 ± 0.00010 | 0.03320 ± 0.00034 |

![sensitivity](../figures/gru/colorado_sweep/sensitivity_settings.png)
![curves](../figures/gru/colorado_sweep/sensitivity_curves.png)

- Sensitive to: the loss (MAE vs Huber) and the station attributes. Together −17% / −10% / −6%, and the seeds agree to 0.00002 at 1 day.
- Table and figure: the 5 best of the 11 settings tried, plus the default. The other 6 (dropout alone, wider model, 60-day window, weight decay) are in `results/colorado/gru_sweep/sensitivity.csv`.
- Not sensitive to: weight decay, a 60-day window. Inside the seed spread (not shown).
- Dropout and width: help a little at 1 day, little or nothing at 3 and 7 days.
- Seed spread of the baseline is itself 4% at 1 day (0.00612, 0.00651, 0.00661): one run is not enough to rank settings.
- Curves: the baseline's validation error barely moves after epoch 1 and drifts up at 7 days (overfits at once); the chosen setting falls for 20 to 30 epochs at 1 and 3 days with the seeds on top of each other.
- Best of 12 on 9 validation stations is a flattering pick. The test groups and the second region (next section) are the check.
- Skill and kept epoch per setting: `results/colorado/gru_sweep/sensitivity.md`; per run: `sensitivity_runs.csv`. Made by `pipeline/rnn/jobs/sensitivity.py`.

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

![GRU variants, both regions](../figures/gru/variants_skill.png)

- Figure: the three test groups in one panel per region, for the default and the 3 variants with the best validation skill. All six, and the validation group: the tables above and `variants.csv`.

- The chosen model is best or tied for best on MAE skill in both regions. The validation pick held up on test.
- MAE loss is the change that transfers. It adds 1 to 9 points of skill in both regions, most at 3 days.
- Dropping station attributes helps on Colorado (33 training stations) and does nothing on Four Corners (163). Read: attributes hurt when there are too few stations to learn them from, not in general.
- Dropout 0.2 on top: no consistent effect anywhere.
- The loss trade-off is confirmed in both regions. MAE-loss variants have the worst RMSE and R² at 7 days and the largest dry bias; Huber-loss variants keep bias near the untuned model's.
- More stations beat tuning at 1 and 3 days: Four Corners untuned (28.1 / 19.0) is ahead of Colorado tuned (25.5 / 18.5).
- One seed each. Gaps under about a point between neighbours mean nothing.
- All groups, RMSE, R², bias and intervals: `results/<region>/gru_variants/variants.csv`.

## A bug worth recording

- First run: validation MAE 0.0229, three times worse than persistence, while training loss looked fine.
- Cause: scale. A day's change is about 0.01. Random starting weights give outputs around 0.03 for any input. Training fixes that at the training stations, but a new station's attributes land elsewhere and keep the random offset.
- Fix: the last layer starts at zero (an untrained model IS persistence, for any station), and the target is divided by its training spread.
- After: 0.00612 (untuned, Colorado, 1 day). Same data, same architecture.
- Lesson for the report: with a delta target, initialization has to be at the delta's scale. New-station evaluation is what exposed it; a split by time only would have hidden it.

## Checks done

- Window ends the day before the target for the 1-day model (days t−30 … t−1). No target-day value enters the inputs.
- Normalization from training stations before the gap week only.
- Refit model trained only on days before 2025-12-25; all 2026 rows are untouched until prediction.
- Predictions finite, no duplicate station-days, targets equal to the daily table's values exactly.

## Reproduce

- Train and predict: `pipeline/rnn/` (see `pipeline/README.md`). Settings sweep: `sweep.sh`; the six variants: `top.sh`.
- Tables and figures: `pipeline/rnn/jobs/report.py`, `compare.py` (once per region for the table, then `compare.py figure` for both regions together), `sensitivity.py`; the all-model figures: `pipeline/jobs/figures.py`. pandas, pyarrow, matplotlib; no Spark, no GPU.
