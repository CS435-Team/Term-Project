# Software deliverable (task #14)

## Setup

The measured cluster runs used Apache Spark **4.1.1**, Hadoop **3.4.2**, Java **17**,
and Python **3.13.5** on Helena. Use the cluster's Spark distribution; installing a
second `pyspark` package into the environment can select a different version.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export SPARK_HOME=/path/to/spark-4.1.1
export PATH="$SPARK_HOME/bin:$PATH"
export PYSPARK_PYTHON="$(command -v python)"
spark-submit --version
java -version
```

`requirements.txt` pins the core evaluation/plotting libraries observed in the
project environment, not a complete transitive lockfile. In standalone/YARN mode,
Python and its libraries must be available at the same path on every executor.
The GRU is optional and has a separate GPU/CPU environment; see
[the GRU instructions](../pipeline/README.md#the-gru). These core pins do not claim
to reproduce a particular CUDA build.

## Get the data

The full regional extracts are not stored in Git. Download from the
[International Soil Moisture Network](https://ismn.earth/) using its data access
interface and the required account/access terms. Select SNOTEL and USCRN,
Colorado or the project's Southwest scope, all required variables and static
metadata, and the dates 2016-12-01 through 2026-11-30. Choose the separate-files
header-and-values format. Preserve the network acknowledgements and citations.
See [design.md](design.md) for the experiment scope and
[ismn_example/README.md](../ismn_example/README.md) for the archive layout.

Extract so the raw root directly contains `SNOTEL/STATION/*.stm` and
`USCRN/STATION/*.stm`, with the accompanying static-variable CSV files. Point
`RAW` at that root, not at a parent of an extra archive directory. On HDFS:

```bash
hdfs dfs -mkdir -p /ismn-reproduction/colorado/raw
hdfs dfs -put /path/to/extracted/SNOTEL /path/to/extracted/USCRN /ismn-reproduction/colorado/raw/
mkdir -p local
cp config/project.env.example local/project.env
# Edit local/project.env for your master, HDFS namespace and shared Python path.
set -a
source local/project.env
set +a
```

The example selects YARN; replace `SPARK_OPTS` with your actual cluster master
and executor settings. Local files on a standalone cluster must be shared with
all workers; HDFS avoids that assumption. Do not reuse the team's final output
namespace for a new reproduction.

## Run the stages

The maintained full-model route is `pipeline/mvp.sh`. `plan` displays ingestion,
preprocessing, baseline and forest commands before launching them. Each stage
prints the exact `spark-submit` command, logs it, records wall time in
`results/colorado/mvp/steps.csv`, and refuses partial pre-existing output.

```bash
bash pipeline/mvp.sh colorado plan
bash pipeline/mvp.sh colorado ingest
bash pipeline/mvp.sh colorado preprocess
bash pipeline/mvp.sh colorado baseline
bash pipeline/mvp.sh colorado random_forest
bash pipeline/mvp.sh colorado evaluate
```

`all` runs the first four processing stages; **evaluation is a separate step**.
Evaluation includes only prediction directories that exist. Set `EVAL_SETS`
explicitly and inspect the printed `scoring together` list. Add the GRU only after
following its separate training/export instructions. The final report's exact
model variants and scores are indexed in [results/README.md](../results/README.md).

Equivalent stage commands, after loading the configuration above, are:

```bash
DATA="$HDFS_ROOT/mvp/colorado"
RESULTS="$PWD/results/colorado/mvp"
# SPARK_OPTS and HORIZONS are intentionally shell word lists.
spark-submit $SPARK_OPTS --driver-memory "$DRIVER_MEMORY" --executor-memory "$EXECUTOR_MEMORY" \
  parse_raw_spark.py --input-root "$RAW" --networks SNOTEL USCRN \
  --start-date "$START_DATE" --end-date "$END_DATE" --output "$DATA/ingest" --min-partitions 24
spark-submit $SPARK_OPTS --driver-memory "$DRIVER_MEMORY" --executor-memory "$EXECUTOR_MEMORY" \
  pipeline/jobs/preprocess.py "$DATA/ingest" "$DATA" "$RESULTS" \
  --horizons $HORIZONS --start-date "$START_DATE" --end-date "$END_DATE"
spark-submit $SPARK_OPTS --driver-memory "$DRIVER_MEMORY" --executor-memory "$EXECUTOR_MEMORY" \
  pipeline/jobs/baseline.py "$DATA" "$RESULTS" --horizons $HORIZONS --refit-on-val
spark-submit $SPARK_OPTS --driver-memory "$DRIVER_MEMORY" --executor-memory "$EXECUTOR_MEMORY" \
  pipeline/jobs/random_forest.py "$DATA" "$RESULTS" --horizons $HORIZONS --save-model
# Example scoring h1. The launcher automatically gathers all configured horizons.
spark-submit $SPARK_OPTS --driver-memory "$DRIVER_MEMORY" --executor-memory "$EXECUTOR_MEMORY" \
  scripts/evaluate.py "$RESULTS/eval-h1" "$DATA/baseline_predictions_h1" "$DATA/rf_predictions_h1" --main rf
```

Do not run both routes into the same output directories. The launcher is preferred
for its completion checks and timing. Model training uses the committed station
split in `splits/stations.json`; keep it fixed when comparing results.

| Stage | Expected output under `$DATA` | Small artifacts under `$RESULTS` |
| --- | --- | --- |
| Ingest | `ingest/measurements`, `station_locations`, `station_metadata`, `run_summary` beneath `ingest/` | launcher log/timing |
| Preprocess (clean + features) | `daily_wide`, `features_h1`, `features_h3`, `features_h7` | `preprocess_run.json` |
| Baselines | `baseline_predictions_h<H>` | metrics and run records |
| Forest | `rf_predictions_h<H>`, saved model if enabled | grid, metrics, importances, run record |
| Evaluate | reads existing predictions | `eval/test_metrics.csv`, breakdown CSVs, `hypotheses.txt` |

## Small Colorado demo

```bash
bash scripts/demo_colorado.sh
# Optional: provide a NEW output directory or an explicit spark-submit path.
SPARK_SUBMIT=/path/to/spark/bin/spark-submit bash scripts/demo_colorado.sh /tmp/new-colorado-demo
```

This uses the committed Colorado sample, keeps July 2025, runs local Spark with
two threads, and verifies ingestion success markers plus nonzero measurement and station counts.
It needs no HDFS, download, GPU, or running standalone cluster. Outputs and the
full log go into a fresh `local/demo-TIMESTAMP/`; `demo-status.txt` is written only
after ingestion and the data checks succeed. Existing output is rejected. It is a smoke demo of
raw parsing, **not** a training benchmark or reproduction of final
model scores. The small sample does not replace the regional station split. It contains moisture
without the matching temperature observations needed to establish thawed soil;
the production cleaning rules correctly exclude those readings. A full
clean/features/train/evaluate demo requires the regional download above.

## Runtime and remaining acceptance items

The full 10-year Southwest ingestion plus daily-cleaning benchmark took about
47.1 minutes with four single-core executors (3.44x faster than one executor).
See [task13-results.md](task13-results.md) for every measured case, input size,
model-grid timings, and shared-cluster limitations. Those timings are for the
original ingest/clean jobs; they are not a measured duration for the full MVP/GRU
workflow. The launcher records new stage durations rather than promising them.

## Source entry points and configuration

The launcher invokes src/ingest.py, src/preprocess.py,
src/train_baselines.py, src/train_rf.py and src/evaluate.py.
Preprocess combines cleaning and features. These entry points delegate to
the tested implementations, which remain in their existing locations.
This provides src/ entry points, not a complete relocation of implementation.

The launcher automatically loads PROJECT_CONFIG (default local/project.env).
Copy config/project.env.example and edit it. Only use trusted shell config
files. Assignments in the file override inherited environment values.

Config includes paths, resources, dates, horizons, networks, refitting,
model saving, RF trees/depths/memory, cleaning thresholds and fill reach.
Cleaning bounds are validated and recorded in preprocessing run metadata.
The committed station split and other scientific constants remain in source.
Custom-config argument propagation and all five entry-point help checks passed.

## Full Colorado workflow demo

Run:
    bash scripts/demo_full_colorado.sh COLORADO_RAW_ROOT NEW_OUTPUT_DIRECTORY

Requires downloaded Colorado data with moisture and temperature observations.
Uses real July 2025 and July 2026 data and the original station split.
Runs ingestion, cleaning/features, baselines, H1 RF and shared-row evaluation.
RF uses 10 trees/depth 3; Spark uses local[2], 4 GiB driver and four shuffle
partitions. Settings are saved in the output project.env.

Verified on Helena in 127 seconds. Five models were scored on shared rows:
validation 198; T1_future 747; T2_new_stations 171; T3_both 214 per model.
Evidence: results/demo/colorado-full/. These are demonstration scores,
not final report results. Existing output directories are rejected.

Validation on Helena (2026-12-04): the ingestion demo completed in **26 seconds**
with Spark 4.1.1, **51,077 measurement rows** and **19 station rows**. All four
ingestion output success markers were present. An existing output-directory
attempt was rejected before Spark started. Shell syntax and `git diff --check`
passed. This is one local-mode run; other machines may take longer.
