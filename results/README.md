# results/

Two sets of results live here. They come from different code and are kept apart.

| Folder | From |
| --- | --- |
| `eval/`, `eval_v2_huber/`, `h1/`, `h3/`, `h7/`, `rf/` | the initial pipeline (`jobs/`, `scripts/`): the first reported runs |
| `<region>/mvp/`, `<region>/gru*/` | the streamlined pipeline (`pipeline/mvp.sh`, folders named `mvp`) and the GRU (`pipeline/rnn/`) |

`<region>` is `colorado` or `four_corners`. Nothing under a region folder is read or
written by the initial scripts, and the initial pipeline's folders are never written by `pipeline/`.

## Streamlined pipeline and GRU: where things are

All runs: 2016-12-01 to 2026-11-30, horizons 1, 3 and 7 days, the project's station and time split.

| What | Tables (`results/<region>/`) | Figures (`figures/`) |
| --- | --- | --- |
| **Final comparison**: linear, Huber, forest and GRU on the same rows | `mvp/eval/test_metrics.csv`, `mvp/eval/by_*.csv` | `mvp/models_skill_by_horizon` (both regions), `mvp/models_mae_rmse_r2_*` and `mvp/models_metrics.md` (MAE, RMSE, R²); per region: `mvp/<region>/eval/` |
| Spark baselines on their own rows | `mvp/test_metrics.csv`, `mvp/val_metrics.csv` | `mvp/<region>/skill_by_horizon` |
| Linear and Huber grid search | `mvp/grids.csv` | |
| Forest grid search, final scores, importances | `mvp/rf_grid.csv`, `mvp/rf_metrics.csv`, `mvp/rf_importances.csv` | `mvp/<region>_forest_grid`, `mvp/forest_importance` |
| Seconds per step | `mvp/timings.csv` (latest run), `mvp/steps.csv` (every attempt) | `mvp/timing_by_stage` (initial against streamlined) |
| **Final GRU** (MAE loss, no station attributes) | `gru_tuned/` | `gru/<region>_tuned/` |
| GRU with default settings | `gru/` | |
| Six GRU variants on the test groups | `gru_variants/variants.csv` | `gru/variants_skill` (both regions) |
| GRU sensitivity analysis (Colorado only: 12 settings × 3 seeds) | `gru_sweep/sensitivity.md` | `gru/colorado_sweep/` |

Notes with the numbers and what they show: `doc/gru-notes.md` (models) and `doc/mvp-notes.md`
(timings, check against the initial pipeline, grid search). How to run: `pipeline/README.md`.

Run records (`*_run.json`) have the cluster address and absolute folders replaced by
`spark://MASTER` and repo-relative paths.
