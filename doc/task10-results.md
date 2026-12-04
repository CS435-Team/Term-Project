# Task 10: H1/H3/H7 Random Forest results

## H1 strict data and validation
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

## Strict final-model reload verification

All three final refitted preprocessing pipelines and forests were loaded
from disk and used to regenerate RF test predictions. Station-day keys
and counts matched the saved exports, with no duplicate keys or nonfinite
predictions. Every prediction matched within an absolute tolerance of 1e-12:
- H1: 59,452 predictions.
- H3: 57,752 predictions.
- H7: 56,965 predictions.

This check computed no test-performance metrics.

## Filled-lag experiment

Following the proposed lag experiment in doc/design.md, fill models train
on fill_ok rows, using sm_mean_lag3_fill and sm_mean_lag7_fill plus their
age columns. Each fill reaches at most three extra days backward.
sm_mean_lag1 remains exact and is the delta reference and persistence prediction.

Each horizon tested the same nine tree/depth combinations as the strict
grids. Preprocessing was fitted on training only. Selection used MAE on
strict validation rows; extra validation rows were scored separately.
H1 fill won the proposed H1 selection rule, so fill was also run for H3/H7.
The lag experiment section of the design was marked not yet team-reviewed.

| Horizon | Fill train rows | Strict validation rows | Trees | Depth | Fill RF MAE | Strict RF MAE | Fill RF RMSE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| H1 | 189,282 | 33,233 | 100 | 5 | 0.005922893 | 0.005999390 | 0.014810487 |
| H3 | 182,141 | 32,187 | 50 | 5 | 0.016650576 | 0.016774238 | 0.031010361 |
| H7 | 178,573 | 31,753 | 50 | 5 | 0.031135530 | 0.031189001 | 0.046653464 |

Fill RF validation MAE was approximately 1.28%, 0.74%, and 0.17% lower
than the selected strict RF at H1, H3, and H7 respectively.
These compare separately tuned models trained on different row populations;
they do not isolate the effect of filling from additional training data.
No statistical-significance claim is made.

### Extra validation rows

These rows have usable filled lags but lack at least one exact moisture lag.
The strict model cannot predict them under its input policy.

| Horizon | Extra rows | Fill RF MAE | Persistence MAE | Fill RF RMSE | Persistence RMSE |
| --- | ---: | ---: | ---: | ---: | ---: |
| H1 | 6,027 | 0.006495258 | 0.007418535 | 0.013140506 | 0.013783283 |
| H3 | 5,489 | 0.017135165 | 0.019031350 | 0.027804084 | 0.029988108 |
| H7 | 5,193 | 0.030952577 | 0.033611599 | 0.043224660 | 0.048531081 |

Results and settings are in results/rf/h1-fill-delta/,
results/rf/h3-fill-delta/, and results/rf/h7-fill-delta/.
All selected training-only models reproduced strict validation count and
MAE on reload. Validation results are not final-refit test scores.

### Fill final fit and handoff

Preprocessing and forests were refitted on all usable train/train and
val/train rows before 2025-12-25, including extra validation rows.

| Horizon | Refit rows | T1 rows/model | T2 rows/model | T3 rows/model | Reload-verified RF predictions |
| --- | ---: | ---: | ---: | ---: | ---: |
| H1 | 228,542 | 26,740 | 35,740 | 5,904 | 68,384 |
| H3 | 219,817 | 25,684 | 34,336 | 5,670 | 65,690 |
| H7 | 215,519 | 24,961 | 33,532 | 5,531 | 64,024 |

Final model directories on Helena:
- ~/cs435-rf/h1-fill-delta-grid-20261204T064648Z/final_train_val
- ~/cs435-rf/h3-fill-delta-grid-20261204T065934Z/final_train_val
- ~/cs435-rf/h7-fill-delta-grid-20261204T071307Z/final_train_val

Each final preprocessing pipeline and forest was reloaded. Regenerated RF
predictions matched exported station-day keys and counts, with no duplicate
keys or nonfinite predictions, within absolute tolerance 1e-12.
RF and persistence exports have matching counts. No test metrics were computed.
Future rows from original validation stations remain omitted.

Archives contain only predictions/ and manifest.json, including rf and
matched persistence. Contents were checked, Windows download SHA256 values
matched Helena, and all three archives were uploaded to the team Drive.

| Archive | SHA256 |
| --- | --- |
| task10-h1-fill-delta-predictions.tar.gz | 7bf9c6d00f4263099737ceb98212afd857d0d95f9630de888e70425b754a9297 |
| task10-h3-fill-delta-predictions.tar.gz | 38089ef99db2684ca248d3e32786e70d6068251a3448769eee80dcbe849bea09 |
| task10-h7-fill-delta-predictions.tar.gz | a9f06ef34945f6110981f148da35592bd4ae4ef88eaa9811072f4f576c097048 |

Strict and fill archives both use model names rf and persistence.
Evaluate them separately or explicitly rename variants before combining;
loading both unchanged creates conflicting prediction keys.
Use shared keys when comparing models with different coverage.

## Station-attribute ablation

The no-static variant removes latitude, longitude, elevation, clay/sand/silt
fractions, climate class, and land cover. It retains weather, moisture,
calendar and fill-age predictors. Station IDs are not predictors in either model.

Each horizon uses the full fill model's selected tree count and depth:
H1 100/5, H3 50/5, H7 50/5. These are fixed-configuration ablations,
not separately tuned no-static grids. Seed and featureSubsetStrategy remain
435 and onethird. Removing predictors also changes the number of candidate
features sampled under onethird.

| Horizon | Strict validation rows | Full fill RF MAE | No-static MAE | MAE reduction from adding static attributes |
| --- | ---: | ---: | ---: | ---: |
| H1 | 33,233 | 0.005922893 | 0.005928975 | 0.10% |
| H3 | 32,187 | 0.016650576 | 0.016693547 | 0.26% |
| H7 | 31,753 | 0.031135530 | 0.031148501 | 0.04% |

Reduction is 1 - MAE(full) / MAE(no-static). These validation estimates
are below 10%; final paired test evaluation is needed for the RQ3 verdict.
All three saved training-only models reproduced validation count and MAE
on reload. Small results are in results/rf/h{1,3,7}-fill-no-static/.

### Ablation final fit and handoff

Final preprocessing and forests were refitted on the same usable train +
validation populations as the full fill models, before 2025-12-25.

| Horizon | Refit rows | T1 rows/model | T2 rows/model | T3 rows/model | Reload-verified predictions |
| --- | ---: | ---: | ---: | ---: | ---: |
| H1 | 228,542 | 26,740 | 35,740 | 5,904 | 68,384 |
| H3 | 219,817 | 25,684 | 34,336 | 5,670 | 65,690 |
| H7 | 215,519 | 24,961 | 33,532 | 5,531 | 64,024 |

Final model directories on Helena:
- ~/cs435-rf/h1-fill-no-static-20261204T074231Z/final_train_val
- ~/cs435-rf/h3-fill-no-static-20261204T074319Z/final_train_val
- ~/cs435-rf/h7-fill-no-static-20261204T074353Z/final_train_val

Each final model was reloaded and reproduced exported prediction keys,
counts and values within absolute tolerance 1e-12, with no duplicate keys
or nonfinite predictions. No test-performance metrics were computed.

Archives contain predictions/ and manifest.json, with model names
rf_no_static and persistence. Contents were checked, Windows download
checksums matched Helena, and archives were uploaded to the team Drive.

| Archive | SHA256 |
| --- | --- |
| task10-h1-fill-no-static-predictions.tar.gz | 55a6966cb2e21e2d9970d0692bf7940af912732af83a97c1ca807f45e30c39ca |
| task10-h3-fill-no-static-predictions.tar.gz | 9d628e73fdea8edc99ab0b838e565ce512f4a91e193b7e337f393289b359b568 |
| task10-h7-fill-no-static-predictions.tar.gz | dc35ead8ab515493f660535d0d20c6fd388080a7ed34afdd903655914b59afc6 |

Evaluate alongside full fill RF using --main rf --ablation rf_no_static.
Exclude strict RF exports from that run. Identical persistence copies can
be collapsed by the evaluator's full-row deduplication; conflicting copies
must still be rejected.

## Remaining work

- Task #11: incorporate fill RF predictions into final scoring and breakdowns.
- Task #11: paired full-fill versus no-static test evaluation for RQ3.
- Task #10 remains open pending the remaining experiments.
