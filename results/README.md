# results/

Two sets of results live here. They come from different code and are kept apart.

| Folder | From | Notes |
| --- | --- | --- |
| `eval/`, `eval_v2_huber/`, `h1/`, `h3/`, `h7/`, `rf/` | the team pipeline (`jobs/`, `scripts/`) | the team's reported runs |
| `<region>/mvp/` | the mvp pipeline (`pipeline/mvp.sh`) | Spark: preprocess, baselines, forest; `steps.csv` has seconds per step |
| `<region>/gru*/` | the GRU (`pipeline/rnn/`) | tables from `pipeline/rnn/jobs/report.py`; `gru` is the untuned model, `gru_<name>` a variant |

`<region>` is `colorado` or `four_corners`. Nothing under a region folder is read or
written by the team scripts, and the team folders are never written by `pipeline/`.

Run records (`*_run.json`) have the cluster address and absolute folders replaced by
`spark://MASTER` and repo-relative paths.
