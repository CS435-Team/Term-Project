# pipeline/

The streamlined pipeline: a self-contained route from the raw ISMN files to scored forecasts
(`mvp.sh`; its folders are named `mvp`), plus a GRU forecaster. It shares only the raw files
and `splits/stations.json` with the initial pipeline in `jobs/` and `scripts/`, and writes to
its own folders.

```
pipeline/
  mvp.sh            launcher: ingest -> preprocess -> baseline -> random_forest (-> evaluate)
  run.sh            launcher for the initial pipeline's scripts, stage by stage
  jobs/             the Spark jobs the launchers submit
  rnn/
    setup_env.sh  run.sh  sweep.sh  top.sh      run on a machine with a GPU
    jobs/           export (Spark), training, prediction, report, comparison, sensitivity;
                    train_spark.py trains the same GRU on the Spark executors
```

Nothing here names a machine, a login or a home folder. Every location is either worked out
from where the scripts sit or passed in as a variable. Each script prints its full usage
and settings when run without arguments.

## On the Spark cluster

Copy the repo to the master node and run from anywhere:

```bash
pipeline/mvp.sh REGION plan        # shows what would run or be skipped
pipeline/mvp.sh REGION all
```

| Variable | Meaning | Default |
| --- | --- | --- |
| `HDFS_ROOT` | where regions live on HDFS | `hdfs:///ismn` |
| `RAW` | raw files, `NETWORK/STATION/*.stm` | `$HDFS_ROOT/REGION/raw` |
| `INGEST` | an existing hourly table to use instead of ingesting | none |
| `START_DATE`, `END_DATE` | inclusive window | 2016-12-01 to 2026-11-30 |
| `HORIZONS` | forecast distances in days | `1 3 7` |
| `DRIVER_MEMORY`, `EXECUTOR_MEMORY`, `SPARK_OPTS` | passed to spark-submit | `4g`, `2g`, none |
| `SAVE_MODEL` | `1` keeps each fitted forest on HDFS and lists its splits in `rf_splits.csv` | `0` (not saved) |

- Data goes to `$HDFS_ROOT/mvp/REGION/`.
- Small tables, timings (`steps.csv`) and logs go to `results/REGION/mvp/` beside the code.
- `python pipeline/jobs/figures.py results figures/mvp` (laptop, no Spark) writes `timings.csv`,
  the forest grid figures and the forest importance figure from those tables.
- `pipeline/run.sh` also takes `WORK_ROOT`: a folder every worker can see, for the initial
  forest scripts' models. Default: two levels above the code.

Example with everything spelled out:

```bash
HDFS_ROOT=hdfs:///projects/soil RAW=hdfs:///incoming/colorado EXECUTOR_MEMORY=4g \
    pipeline/mvp.sh colorado all
```

## The GRU

Training needs a GPU and no Spark, so it runs elsewhere. The cluster makes one small
Parquet table; the GPU machine trains and predicts; the predictions go back for scoring.

1. Cluster: `pipeline/mvp.sh REGION rnn_export`, then
   `hdfs dfs -get $HDFS_ROOT/mvp/REGION/rnn_daily SOMEWHERE`.
2. Copy `pipeline/rnn/` and that folder to the GPU machine, laid out as:

   ```
   WORK/code/                     the contents of pipeline/rnn/
   WORK/data/REGION/rnn_daily/    the export
   ```

   Any copy tool works, for example
   `rsync -a pipeline/rnn/ USER@GPU_HOST:WORK/code/`.
3. GPU machine:

   ```bash
   bash WORK/code/setup_env.sh                 # once
   bash WORK/code/run.sh REGION 1 3 7          # -> WORK/runs/REGION/h<H>/
   ```

4. Copy `WORK/runs/REGION/h<H>/gru_predictions_h<H>/` back to the cluster and
   `hdfs dfs -put` each into `$HDFS_ROOT/mvp/REGION/`.
5. Cluster: `MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate` scores every model present
   on the days all of them predicted.

| Variable | Meaning | Default |
| --- | --- | --- |
| `RNN_ROOT` | the `WORK` folder | the folder holding `code/` |
| `RUNS` | where a run is written | `$RNN_ROOT/runs/REGION` |
| `TRAIN_OPTS` | options for `jobs/train.py` | none |
| `TORCH_INDEX_URL` | force a PyTorch build in `setup_env.sh` | picked from the driver |

- `sweep.sh REGION HORIZON` tries a list of settings with several seeds, validation only.
- `top.sh REGION` trains the best of those in full, each into `runs/REGION_<name>/`.
- `jobs/report.py`, `jobs/compare.py` and `jobs/sensitivity.py` (the sweep; `--top 5` shows the 5 best settings) turn fetched runs
  into tables and figures. They need pandas, pyarrow and matplotlib, and neither Spark nor a GPU.

### The GRU trained on Spark

`pipeline/mvp.sh REGION rnn_spark` trains the same model on the cluster instead of a GPU box:
Spark's `TorchDistributor` starts `RNN_PROCESSES` training processes on the executors, each
computes the gradient on its share of every batch, and the gradients are averaged
(`jobs/train_spark.py` explains the method). No copying to another machine: it reads
`rnn_daily` from HDFS and writes `gru_spark_predictions_h<H>` beside the other models.

```bash
pipeline/mvp.sh REGION rnn_export
PYSPARK_PYTHON=/path/every/node/sees/venv/bin/python RNN_PROCESSES=4 \
    TRAIN_OPTS="--loss mae --no-static" pipeline/mvp.sh REGION rnn_spark
EVAL_SETS="baseline rf gru gru_spark" MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate
```

- The Python named by `PYSPARK_PYTHON` must exist at that path on the driver and every
  worker, with `torch` (a CPU build is enough), `numpy`, `pandas` and `pyarrow`.
- Each process needs a free executor slot at the same moment, so `RNN_PROCESSES` cannot
  exceed the cluster's free cores. `RNN_PROCESSES=1` is the one-process baseline for timing.
- The run folder `results/REGION/mvp/gru_spark/` has the same layout as a GPU run, so
  `jobs/report.py` and `jobs/compare.py` read it.

Where the results are and what they show: `results/README.md`, `doc/gru-notes.md`,
`doc/mvp-notes.md`.
