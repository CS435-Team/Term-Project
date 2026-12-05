# Streamlined pipeline: timings, checks and grid search

Spark runs of the streamlined pipeline (`pipeline/mvp.sh`; its folders are named `mvp`) on both regions, 2016-12-01 to 2026-11-30. Model scores are in `doc/gru-notes.md` ("Final comparison on shared rows").

## Timings

5 executors, 1 core and 2 GiB each. Seconds per step, latest finished run (`results/<region>/mvp/timings.csv`; every attempt is in `steps.csv`).

| Step | What it does | Colorado | Four Corners | Ratio |
| --- | --- | ---: | ---: | ---: |
| ingest | raw `.stm` files to hourly table | 285 | not run | |
| preprocess | hourly table to daily table and features, 3 horizons | 34 | 91 | 2.7× |
| baseline | persistence, climatology, linear and Huber grids, 3 horizons | 96 | 108 | 1.1× |
| random_forest | 9-setting grid, final fit and scoring, 3 horizons | 467 | 1,108 | 2.4× |
| rnn_export | daily table to one Parquet file for the GRU | 14 | 17 | 1.2× |
| evaluate | all models on shared rows, intervals | 43 | 31 | 0.7× |
| Size | daily rows / stations | 188,209 / 58 | 805,107 / 233 | 4.3× / 4.0× |

- Four Corners has 4.3× the rows; no step takes 4.3× as long. Preprocess 2.7×, forest 2.4×, baselines 1.1×.
- Baselines and export barely move: at this size they are mostly Spark start-up and job overhead, not data.
- Forest is the cost: 71% of Colorado's time after ingest, 82% of Four Corners'.
- Ingest was run on Colorado only; Four Corners started from an hourly table already on HDFS. It is the heaviest step per row (285 s for the smaller region).
- GRU, for scale: about 0.1 s per epoch on one GPU for Colorado, 20 to 30 epochs.
- Single runs on a shared cluster. Read differences under about 20% as noise.

## Check against the initial pipeline

Initial pipeline = the project's first scripts (`clean_daily_spark.py`, `jobs/build_features.py`, `scripts/baselines.py`, `jobs/train_rf.py`), run stage by stage with `pipeline/run.sh`. Streamlined = `pipeline/mvp.sh`.

The initial pipeline was run on the same cluster, same raw data, dates and split, the same day. Four Corners used the same hourly table in both; Colorado's was ingested again for the streamlined run. Its outputs are the reference and are not kept in the repo; the numbers below are from them.

Does the streamlined pipeline give the same answers?

| What | Compared | Result |
| --- | --- | --- |
| Scored rows | validation counts, both regions; test-group counts, Colorado | identical (Colorado 1 day: 7,677 / 4,792 / 7,140 / 1,453), except one row at 3 days (4,610 vs 4,609) |
| Persistence, climatology, linear, Huber | validation MAE, RMSE, R²: 24 model-horizon cells | identical to every printed digit |
| Linear and Huber grids | 54 settings (27 per region) | every validation MAE identical; same setting chosen in all 12 searches |
| Daily table | row counts | Four Corners identical (805,107); Colorado 188,209 vs the initial pipeline's 188,261, 52 rows (0.03%) |
| Forest grid | 54 settings, same validation rows | not identical: median 1.1% apart on Colorado, 0.5% on Four Corners |

- Preprocessing and the baselines are a faithful rewrite: same rows in, same numbers out.
- Colorado's 52 daily rows and the one 3-day row are unexplained. The separate ingest is the likely source; Four Corners, on a shared hourly table, matches exactly. No baseline score moves.
- The forest is not expected to match, for two reasons. It is a different model by design: the initial pipeline's is trained on days with exact moisture lags only, the streamlined default on the same days as the baselines (filled lags). And Spark forests are not repeatable run to run: the same setting gave 0.00635 and 0.00642 in two runs of the streamlined code.
- Forest, what does agree: depth 5 wins all 6 searches in the streamlined pipeline and 5 of 6 in the initial one, and the worst gap at depth 5 is 2.3%.
- Forest test scores are on different rows (exact-lag days vs all baseline days), so they are close, not equal: MAE within about 3%, skill within 2 points in every group.

Runtimes, seconds:

| Stage | Colorado: initial | Colorado: streamlined | Four Corners: initial | Four Corners: streamlined |
| --- | ---: | ---: | ---: | ---: |
| hourly table to features | 150 | 34 | not timed | 91 |
| baselines, 3 horizons | 132 | 96 | 144 | 108 |
| random forest, 3 horizons | 612 | 467 | 1,225 | 1,108 |
| evaluate | 20 | 43 | 23 | 31 |
| Sum without evaluate | 894 | 597 | 1,369 (no features) | 1,216 (no features) |

![timing](../figures/mvp/timing_by_stage.png)

- Features: 4.4× faster on Colorado. One Spark job for cleaning and all three horizons, where the initial pipeline runs four.
- Baselines: 25 to 27% faster. Forest: 10 to 24% faster.
- The forest gain is start-up, not fitting. Time inside the 27 grid fits is the same in both codes (Colorado 383 s vs 388 s, Four Corners 891 s vs 944 s); the initial launcher starts nine Spark applications for the forest, the streamlined one starts one.
- So the saving is roughly fixed per region (about 120 to 150 s on the forest) and shrinks as a share when the data grows: 24% on Colorado, 10% on Four Corners.
- Evaluate is slower in the streamlined runs because it scores more: 9 prediction sets including the GRU, against the initial run's 6.
- Single runs on a shared cluster. Gaps under about 20% could be noise; the features gap is not.

## Grid search: linear and Huber

Validation MAE, new stations before 2026. **Bold** = chosen. Full grid: `results/<region>/mvp/grids.csv`.

Linear regression:

| regParam | elasticNet | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | **0.00724** | **0.02046** | **0.03661** | **0.00619** | **0.01751** | **0.03256** |
| 0.0001 | 0 | 0.00729 | 0.02050 | 0.03664 | 0.00623 | 0.01755 | 0.03259 |
| 0.0001 | 0.5 | 0.00732 | 0.02053 | 0.03666 | 0.00621 | 0.01753 | 0.03258 |
| 0.001 | 0 | 0.00780 | 0.02088 | 0.03685 | 0.00667 | 0.01790 | 0.03281 |
| 0.001 | 0.5 | 0.00783 | 0.02101 | 0.03708 | 0.00650 | 0.01773 | 0.03270 |

Huber regression:

| regParam | epsilon | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1.35 | **0.00672** | **0.01833** | 0.03339 | 0.00585 | 0.01579 | 0.02928 |
| 0.0001 | 1.35 | 0.00672 | 0.01833 | 0.03339 | 0.00585 | 0.01579 | 0.02928 |
| 0.001 | 1.35 | 0.00672 | 0.01833 | 0.03339 | 0.00585 | 0.01579 | 0.02928 |
| 0 | 1.1 | 0.00673 | 0.01833 | **0.03321** | **0.00581** | **0.01568** | **0.02897** |

- Linear: no regularization wins everywhere. `regParam` 0.001 costs up to 8%, most at 1 day.
- Huber: flat. `regParam` changes nothing to 5 digits; `epsilon` 1.1 vs 1.35 moves MAE by about 1% at most.
- The loss matters more than any setting: Huber beats the best linear by 6 to 11% at every horizon in both regions.

## Grid search: random forest

Validation MAE on rows with exact lags. **Bold** = chosen. Seconds = that setting's fits summed over the three horizons. Full grid: `results/<region>/mvp/rf_grid.csv`.

| Trees | Depth | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d | CO seconds | FC seconds |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50 | 5 | **0.00726** | **0.02068** | **0.03628** | 0.00595 | **0.01666** | **0.03114** | 4 | 7 |
| 100 | 5 | 0.00729 | 0.02083 | 0.03662 | **0.00595** | 0.01669 | 0.03115 | 4 | 9 |
| 200 | 5 | 0.00728 | 0.02070 | 0.03656 | 0.00595 | 0.01668 | 0.03114 | 6 | 16 |
| 50 | 10 | 0.00876 | 0.02332 | 0.03840 | 0.00598 | 0.01688 | 0.03169 | 11 | 20 |
| 100 | 10 | 0.00848 | 0.02334 | 0.03843 | 0.00598 | 0.01685 | 0.03155 | 19 | 38 |
| 200 | 10 | 0.00829 | 0.02324 | 0.03865 | 0.00596 | 0.01682 | 0.03160 | 34 | 81 |
| 50 | 15 | 0.01011 | 0.02624 | 0.04072 | 0.00642 | 0.01775 | 0.03301 | 46 | 110 |
| 100 | 15 | 0.00946 | 0.02529 | 0.04003 | 0.00640 | 0.01772 | 0.03271 | 88 | 219 |
| 200 | 15 | 0.00954 | 0.02556 | 0.04056 | 0.00635 | 0.01760 | 0.03269 | 175 | 443 |

![Colorado forest grid](../figures/mvp/colorado_forest_grid.png)
![Four Corners forest grid](../figures/mvp/four_corners_forest_grid.png)

- Depth is the sensitive setting, and deeper is worse. Depth 15 vs 5 at 1 day: +39% MAE on Colorado, +8% on Four Corners.
- The penalty shrinks with more stations (33 vs 163 in training): deep trees memorize stations, and that does not carry to new ones.
- Number of trees: no effect at depth 5 (under 1%).
- Cost goes the other way: depth 15 is 80% of the grid's time (175 s and 443 s for 200 trees) for the worst scores.
- Chosen depth 5 is the shallow edge of the grid. A shallower forest was not tried and might do better.
- Forest fits are not exactly repeatable run to run (same setting: 0.00635 vs 0.00642).

## What the forest relies on

Spark's feature importance for the chosen forest, summed over the inputs in each group, % (`figures/mvp/forest_importance.csv`; per input: `results/<region>/mvp/rf_importances.csv`).

| Group | CO 1 d | CO 3 d | CO 7 d | FC 1 d | FC 3 d | FC 7 d |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| past soil moisture | 43.2 | 61.1 | 70.1 | 59.2 | 75.0 | 76.3 |
| rain | 19.3 | 7.1 | 0.8 | 6.1 | 0.5 | 0.2 |
| air temperature | 14.0 | 6.9 | 4.7 | 18.4 | 6.1 | 2.0 |
| soil temperature | 7.1 | 4.2 | 3.5 | 4.1 | 3.7 | 3.2 |
| snow | 5.1 | 4.1 | 1.3 | 4.2 | 2.0 | 0.9 |
| time of year | 6.2 | 6.0 | 7.6 | 5.9 | 10.2 | 13.7 |
| station attributes | 5.1 | 10.5 | 12.1 | 2.1 | 2.5 | 3.6 |

![forest importance](../figures/mvp/forest_importance.png)

- Past soil moisture dominates and grows with the horizon.
- Weather only matters for tomorrow: rain and air temperature fade to almost nothing by 7 days. Nothing in the inputs says what the weather will do in between.
- Time of year fills in at longer horizons, most on Four Corners.
- Station attributes get 3 to 4 times the weight on Colorado (33 training stations) that they get on Four Corners (163). Same pattern as the GRU sweep: with few stations the model uses attributes to tell stations apart.
- Importance = gain of each split weighted by the rows reaching it, averaged over trees. Correlated inputs share credit, so read groups, not single inputs. One forest per horizon, no spread.

## Reproduce

- `pipeline/mvp.sh REGION all`, then `MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate` (see `pipeline/README.md`).
- Settings these runs used: `HORIZONS="1 3 7"`, `REFIT=1`, dates 2016-12-01 to 2026-11-30, executor memory 2g, `SAVE_MODEL=0`.
- `SAVE_MODEL` (default 0): the fitted forests are not kept, so the runs here have no saved model. `SAVE_MODEL=1 pipeline/mvp.sh REGION random_forest` keeps each final forest on HDFS (`rf_model_h<H>/forest`, with its input steps in `rf_model_h<H>/preparation`) and writes every split to `results/<region>/mvp/rf_splits.csv`. Small for these forests (depth 5: under 1 MB per horizon). Needs the forest step run again, and a refit forest will not match the reported one exactly.
- `python pipeline/jobs/figures.py results figures/mvp` writes `timings.csv`, the forest grid figures, `forest_importance` and the all-model figures (`models_*`); with `--initial-timings REGION=runs.csv` it also draws `timing_by_stage`. No Spark.
