# Task 10: H1/H3/H7 Random Forest results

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

## H3 and H7 strict delta results

Both horizons used strict calendar lags, train-only preprocessing, seed 435,
and the same nine-configuration delta grid: trees 50/100/200 and depths
5/10/15. Selection used lowest validation MAE. No H3/H7 direct grids were run.
Runs completed with Spark 4.1.1, local[2], and a 4 GiB driver.

| Horizon | Train rows | Validation rows | Trees | Depth | RF MAE | RF RMSE | Persistence MAE | Persistence RMSE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| H3 | 158,410 | 32,187 | 100 | 5 | 0.016774238 | 0.031016857 | 0.017692649 | 0.032741066 |
| H7 | 155,962 | 31,753 | 200 | 5 | 0.031189001 | 0.046578524 | 0.031965849 | 0.051017869 |

Validation MAE was approximately 5.2% lower than persistence for H3 and
2.4% lower for H7. RF validation bias was +0.000776774 m³/m³ for H3 and
+0.001356891 m³/m³ for H7. These are validation findings, not test claims.

Both selected saved models were reloaded and reproduced their validation
row counts and MAE exactly. Validation predictions were exported separately.

Results, settings, and feature importances:
- results/rf/h3-strict-delta/
- results/rf/h7-strict-delta/

### H3/H7 final fit and handoff

Preprocessing and selected forests were refitted on strict train/train plus
val/train rows before 2025-12-25: 190,597 rows for H3 and 187,715 for H7.
The validation scores above belong to the earlier training-only models.

Model directories on Helena:
- ~/cs435-rf/h3-strict-delta-grid-20261204T053713Z/final_train_val
- ~/cs435-rf/h7-strict-delta-grid-20261204T054919Z/final_train_val

| Test group | H3 rows per model | H7 rows per model |
| --- | ---: | ---: |
| T1_future | 22,897 | 22,645 |
| T2_new_stations | 29,808 | 29,310 |
| T3_both | 5,047 | 5,010 |

Both rf and matched persistence were exported without computing test metrics.
Future rows from original validation stations remain omitted.
Comparison with other models must use shared prediction keys.

Prediction archives:
- task10-h3-strict-delta-predictions.tar.gz
  SHA256: 368e779c3b5a9997547312edd4d7b9dc71791a8365552ba8713b2dd73506cb64
- task10-h7-strict-delta-predictions.tar.gz
  SHA256: 1185af0eb867a3db2deca546dc74f8edb70f1b5c37caab532770bde594778d90

Each archive contains only predictions/ and manifest.json, including rf and
matched persistence, with no models or validation predictions. Archive
contents were checked and Windows downloads matched the Helena SHA256 values.
Both archives were uploaded to the team Drive and the team was notified.

The export and finalization scripts now require a selected_run positional
argument and --horizon {1,3,7}. They read features_dir from params.json and
reject a feature-folder name that does not match the requested horizon.
Existing H1 commands must now supply these arguments too.

## Final-model reload verification

All three final refitted preprocessing pipelines and forests were loaded
from disk and used to regenerate RF test predictions. Station-day keys
and counts matched the saved exports, with no duplicate keys or nonfinite
predictions. Every prediction matched within an absolute tolerance of 1e-12:
- H1: 59,452 predictions.
- H3: 57,752 predictions.
- H7: 56,965 predictions.

This check computed no test-performance metrics.

## Remaining work
- Task #11: incorporate H3/H7 RF predictions into final scoring and breakdowns.
- Filled-lag comparison and station-attribute ablation remain outstanding.
- Task #10 remains open pending the remaining experiments.
