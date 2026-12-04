# Task 10: H1 Random Forest results

## Data and validation
- Features: task6-four_corners-features_h1-20261203.tar.gz.
- Strict calendar lags; horizon 1 day.
- Training: 163,100 rows across 161 stations.
- Validation: 33,233 rows across 35 stations.
- All fitting/tuning targets precede 2025-12-25.
- Temperature medians and categorical indexers fitted on training only.
- No station ID or split labels used as features.
- Seed: 435; featureSubsetStrategy: onethird.
- Spark 4.1.1, local[2], 4 GiB driver.

## Validation comparison

| Model | Trees | Depth | MAE | RMSE |
| --- | ---: | ---: | ---: | ---: |
| Persistence | — | — | 0.006768553 | 0.015352181 |
| Best direct RF | 100 | 10 | 0.007644221 | 0.015789874 |
| Best delta RF | 50 | 5 | 0.005999390 | 0.014827507 |

Each grid tested trees 50/100/200 and depths 5/10/15.
Selection used lowest validation MAE on identical strict rows.
Delta RF predicts sm_mean minus sm_mean_lag1; the latest known moisture
is added back before scoring. Validation bias: +0.000297397 m³/m³.
Delta RF reduced validation MAE by approximately 11.4% versus persistence.
This is a validation finding, not a test-performance claim.

Results, settings, and feature importances:
- results/rf/h1-strict-direct/
- results/rf/h1-strict-delta/

The saved delta model was reloaded and reproduced validation MAE exactly.
An initial 2 GiB grid exhausted Java heap on its final configuration;
the complete 4 GiB rerun supersedes that partial run.

## Final fit and handoff
Selected delta configuration refitted on 196,333 strict train + validation
rows before the gap, including refitting preprocessing.
Original validation scores belong to the earlier training-only model.

Model directory on Helena:
~/cs435-rf/h1-strict-delta-grid-20261204T043747Z/final_train_val

Prediction archive:
task10-h1-strict-delta-predictions.tar.gz

SHA256:
8c8edccd21e8737a164068552ff061a653412cfe1a3c502a5b6edbf37f24b51e

Archive contains predictions/ and manifest.json.
Both rf and matched persistence predictions are included.
Do not load duplicate persistence predictions from another source.

| Test group | Rows per model |
| --- | ---: |
| T1_future | 23,532 |
| T2_new_stations | 30,729 |
| T3_both | 5,191 |

Test predictions were exported without computing test metrics.
Future rows from original validation stations are omitted, following the
existing T1 definition of original training stations.
Evaluation against filled-lag baselines must use shared prediction keys.

## Remaining work
- Task #11: final test scoring and breakdowns.
- Horizons 3 and 7 require corresponding feature tables and model runs.
- Filled-lag comparison and station-attribute ablation remain outstanding.
- This H1 checkpoint does not establish completion of every project experiment.
