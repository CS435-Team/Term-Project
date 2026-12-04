#!/usr/bin/env bash
# The full run for one region: clean -> features -> baselines -> forest -> evaluate.
# Run ON the cluster's master node, from a copy of the repo (pipeline/ next to the team's
# jobs/ and scripts/). See pipeline/README.md.
#
# It holds no modelling logic. Every stage is one spark-submit of a team script, with the
# paths and Spark settings fixed here so a run can be repeated exactly. The one exception
# is jobs/team_baselines_refit.py: the team's scripts/baselines.py plus --refit-on-val.
#
# Usage:
#   pipeline/run.sh REGION STAGE
#
# Stages, in order (each loops over the horizons, except clean and evaluate):
#   clean      clean_daily_spark.py            hourly measurements -> $BASE/clean/daily_wide
#   features   jobs/build_features.py          daily_wide -> $BASE/features_h<H>
#   baselines  pipeline/jobs/team_baselines_refit.py persistence, climatology, linear, Huber
#                                              -> $BASE/$TAG/baselines_h<H>, $RESULTS/h<H>/*.csv
#   rf_grid    jobs/train_rf.py                9 forests on training rows, best by validation MAE
#                                              -> $RF_DIR/h<H>-strict-delta/
#   rf_val     scripts/export_rf_validation.py validation predictions from that forest
#   rf_final   scripts/finalize_rf.py          chosen forest refit on train + validation,
#                                              predictions for the three test groups
#   evaluate   scripts/evaluate.py             all five models, all horizons, shared rows
#                                              -> $RESULTS/eval/*.csv
#   rf         rf_grid, rf_val, rf_final
#   check      count missing or non-finite predictions per folder and model (when evaluate refuses)
#   all        everything above, in order
#   plan       print every command 'all' would run and what it would skip. Runs nothing.
#
# Examples:
#   pipeline/run.sh four_corners plan
#   pipeline/run.sh four_corners all
#   HORIZONS="1" pipeline/run.sh colorado rf
#
# Train + validation refit (REFIT=1, the default): linear, Huber and the forest each pick
# their setting on validation with a training-only model, then are fit again on training +
# validation rows; the refit model predicts the test groups. Validation scores always come
# from the training-only model.
#
# Resumable: a stage whose output exists is skipped, so 'all' can be run again after a
# failure. To redo a stage, remove its output first; the skip line prints the path.
# Nothing is deleted or overwritten by this script. A stage that failed halfway can leave
# a partial output folder behind: remove it, or the next run skips or refuses that stage.
#
# Every stage that runs is recorded:
#   $LOG_DIR/<region>_<stage>[_h<H>]_<time>.log   everything it printed
#   $RESULTS/runs.csv                             when, stage, horizon, status, seconds,
#                                                 code version, Spark settings
#
# Where things go (defaults):
#   HDFS  $HDFS_ROOT/<region>/           daily table and features (shared by every run)
#   HDFS  $HDFS_ROOT/<region>/$TAG/      this run's baseline predictions
#   disk  $WORK_ROOT/ismn-rf/<region>/   forest models and predictions. The forest scripts
#                                        write to a normal folder, so every worker node must
#                                        see it: check with  ssh <worker> ls $WORK_ROOT
#   disk  <code>/results/<region>/$TAG/  small CSVs
#   disk  $WORK_ROOT/ismn-audit/logs/    logs
#
# Environment variables:
#   HORIZONS            default "1 3 7"
#   TAG                 name of this run: its prediction folder in HDFS and its results
#                       folder. Default "rerun". The forest folder is shared between tags.
#   REFIT               1 (default) or 0: refit linear and Huber on train + validation
#   MAIN_MODEL          model the evaluation's verdicts are about, default rf
#   EXTRA_PREDICTIONS   more prediction folders for the evaluate stage, space separated,
#                       e.g. the GRU's from rnn/predict.py once they are in HDFS
#   HDFS_ROOT           default hdfs:///ismn
#   INGEST              folder holding measurements/, station_locations/, station_metadata/.
#                       Default: $HDFS_ROOT/<region>, or $HDFS_ROOT/<region>-parquet
#   DAILY_WIDE          default $BASE/clean/daily_wide, or $BASE/daily_wide if one is there
#   RESULTS             default <code>/results/<region>/$TAG
#   WORK_ROOT           a folder every node can see; default: two levels above the code
#   RF_DIR              default $WORK_ROOT/ismn-rf/<region>
#   LOG_DIR             default $WORK_ROOT/ismn-audit/logs
#   MASTER              passed as --master. Unset = the cluster's Spark default.
#   DRIVER_MEMORY       default 4g (the forest grid ran out of memory at 2g)
#   EXECUTOR_MEMORY     default 2g: all of what each worker offers (Spark's own default is 1g,
#                       which leaves half idle). If a job starts but keeps printing "Initial job
#                       has not accepted any resources", the request does not fit: use 1800m.
#   SHUFFLE_PARTITIONS  default 24
#   SPARK_OPTS          extra spark-submit options, e.g. "--executor-memory 4g"
set -euo pipefail

if [[ $# -ne 2 || "$1" == -* ]]; then
    sed -n '2,81p' "${BASH_SOURCE[0]}" >&2
    exit 2
fi
REGION="$1"
STAGE="$2"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CODE_ROOT="$(dirname "$SCRIPT_DIR")"            # holds jobs/, scripts/, splits/
WORK_ROOT="${WORK_ROOT:-$(dirname "$(dirname "$CODE_ROOT")")}"

HORIZONS="${HORIZONS:-1 3 7}"
TAG="${TAG:-rerun}"
[[ "$TAG" == mvp ]] && { echo "error: the tag 'mvp' belongs to pipeline/mvp.sh; pick another" >&2; exit 2; }
REFIT="${REFIT:-1}"
MAIN_MODEL="${MAIN_MODEL:-rf}"
HDFS_ROOT="${HDFS_ROOT:-hdfs:///ismn}"
BASE="$HDFS_ROOT/$REGION"
RESULTS="${RESULTS:-$CODE_ROOT/results/$REGION/$TAG}"
RF_DIR="${RF_DIR:-$WORK_ROOT/ismn-rf/$REGION}"
LOG_DIR="${LOG_DIR:-$WORK_ROOT/ismn-audit/logs}"
SHUFFLE_PARTITIONS="${SHUFFLE_PARTITIONS:-24}"
PLAN=0
[[ "$STAGE" == plan ]] && PLAN=1

for h in $HORIZONS; do
    case "$h" in 1|3|7) ;; *) echo "error: horizon must be 1, 3 or 7, got '$h'" >&2; exit 2 ;; esac
done

cd "$CODE_ROOT"
# The team scripts this needs. The cleaning job sits at the repo root or in jobs/.
CLEAN_JOB=clean_daily_spark.py
[[ -f jobs/clean_daily_spark.py ]] && CLEAN_JOB=jobs/clean_daily_spark.py
BASELINES_JOB=scripts/baselines.py
BASELINES_OPTS=()
if [[ "$REFIT" == 1 ]]; then
    BASELINES_JOB=pipeline/jobs/team_baselines_refit.py
    BASELINES_OPTS=(--refit-on-val)
fi
for f in "$CLEAN_JOB" jobs/build_features.py "$BASELINES_JOB" jobs/train_rf.py \
         scripts/export_rf_validation.py scripts/finalize_rf.py scripts/evaluate.py \
         scripts/splits.py splits/stations.json; do
    [[ -f "$f" ]] || { echo "error: $CODE_ROOT/$f is missing; copy the repo here from a branch that has it" >&2; exit 1; }
done
grep -q selected_run scripts/export_rf_validation.py scripts/finalize_rf.py || {
    echo "error: the forest export scripts here are the old ones with fixed paths (need the versions that take a run folder and --horizon)" >&2; exit 1; }

exists() { hdfs dfs -test -e "$1" 2>/dev/null; }

if [[ -z "${INGEST:-}" ]]; then
    if exists "$BASE/measurements"; then INGEST="$BASE"
    elif exists "$HDFS_ROOT/$REGION-parquet/measurements"; then INGEST="$HDFS_ROOT/$REGION-parquet"
    else INGEST="$BASE"
    fi
fi
if [[ -z "${DAILY_WIDE:-}" ]]; then
    if ! exists "$BASE/clean/daily_wide" && exists "$BASE/daily_wide"; then DAILY_WIDE="$BASE/daily_wide"
    else DAILY_WIDE="$BASE/clean/daily_wide"
    fi
fi

# Same settings for every stage, so two runs differ only in what runs.csv names.
SUBMIT=(spark-submit
    --driver-memory "${DRIVER_MEMORY:-4g}"
    --executor-memory "${EXECUTOR_MEMORY:-2g}"
    --conf spark.sql.session.timeZone=UTC
    --conf spark.sql.adaptive.enabled=true
    --conf "spark.sql.shuffle.partitions=$SHUFFLE_PARTITIONS")
[[ -n "${MASTER:-}" ]] && SUBMIT+=(--master "$MASTER")
# shellcheck disable=SC2206   # SPARK_OPTS is meant to be split into words
[[ -n "${SPARK_OPTS:-}" ]] && SUBMIT+=($SPARK_OPTS)

CODE_VERSION=unknown
[[ -f .code_version ]] && CODE_VERSION="$(head -1 .code_version)"

record() {   # stage horizon status seconds log
    local file="$RESULTS/runs.csv"
    mkdir -p "$RESULTS"
    [[ -f "$file" ]] || echo "started_utc,region,stage,horizon,status,seconds,code_version,tag,refit,master,shuffle_partitions,driver_memory,log" > "$file"
    echo "$STARTED,$REGION,$1,$2,$3,$4,$CODE_VERSION,$TAG,$REFIT,${MASTER:-cluster-default},$SHUFFLE_PARTITIONS,${DRIVER_MEMORY:-4g},$(basename "$5")" >> "$file"
}

# run_stage NAME HORIZON OUTPUT COMMAND...
#   OUTPUT: an HDFS path or a local path whose presence means "already done".
run_stage() {
    local name="$1" horizon="$2" output="$3"
    shift 3
    local label="$name${horizon:+ h$horizon}" done_already=1
    if [[ "$output" == hdfs:* ]]; then exists "$output" || done_already=0
    else [[ -e "$output" ]] || done_already=0
    fi
    if [[ $done_already -eq 1 ]]; then
        echo "skip   $label: output exists ($output)"
        return 0
    fi
    if [[ $PLAN -eq 1 ]]; then
        echo "would run  $label:"
        echo "    ${SUBMIT[*]} $*"
        return 0
    fi
    mkdir -p "$LOG_DIR"
    STARTED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    local log="$LOG_DIR/${REGION}_${name}${horizon:+_h$horizon}_$(date +%Y%m%dT%H%M%S).log"
    local began=$SECONDS status=ok
    echo "run    $label   (log: $log)"
    # pipefail keeps spark-submit's exit status despite the pipe to tee.
    { echo "+ ${SUBMIT[*]} $*"; "${SUBMIT[@]}" "$@"; } 2>&1 | tee "$log" || status=failed
    record "$name" "${horizon:-}" "$status" "$((SECONDS - began))" "$log"
    echo "$status  $label in $((SECONDS - began)) s"
    [[ "$status" == ok ]]
}

rf_run() { echo "$RF_DIR/h$1-strict-delta"; }   # one forest run folder per horizon

clean() {
    # concatenate is the team's approved sensor policy; the script's own default is not.
    # Done when the daily table exists, including one that was uploaded ready-made.
    run_stage clean "" "$DAILY_WIDE" \
        "$CLEAN_JOB" --input "$INGEST/measurements" --output "$BASE/clean" \
        --sensor-policy concatenate
}

features() {
    for h in $HORIZONS; do
        run_stage features "$h" "$BASE/features_h$h" \
            jobs/build_features.py "$DAILY_WIDE" "$INGEST" "$BASE/features_h$h" \
            --horizon "$h" --report-dir "$RESULTS/features_h$h"
    done
}

baselines() {
    for h in $HORIZONS; do
        run_stage baselines "$h" "$BASE/$TAG/baselines_h$h" \
            "$BASELINES_JOB" "$BASE/features_h$h" "$RESULTS/h$h" --horizon "$h" \
            --predictions-dir "$BASE/$TAG/baselines_h$h" "${BASELINES_OPTS[@]}"
    done
}

rf_grid() {
    for h in $HORIZONS; do
        local run; run="$(rf_run "$h")"
        [[ $PLAN -eq 0 ]] && mkdir -p "$RF_DIR"
        # train_rf.py creates the run folder and refuses an existing one. A folder without
        # params.json is an unfinished grid: a failed run, or one still going in another shell.
        if [[ -d "$run" && ! -f "$run/params.json" ]]; then
            echo "stop   rf_grid h$h: $run exists but has no params.json." >&2
            echo "       If no other run is training it (pgrep -af train_rf), remove it and rerun:" >&2
            echo "         rm -r '$run'" >&2
            [[ $PLAN -eq 1 ]] && continue
            exit 1
        fi
        run_stage rf_grid "$h" "$run/params.json" \
            jobs/train_rf.py "$BASE/features_h$h" "$run" --target-mode delta
        # Keep the small result files with the other results, so the fetch brings them home.
        if [[ $PLAN -eq 0 && -f "$run/params.json" ]]; then
            mkdir -p "$RESULTS/rf/h$h-strict-delta"
            cp "$run"/rf_grid.csv "$run"/params.json "$run"/importances.csv \
               "$run"/persistence_validation.csv "$RESULTS/rf/h$h-strict-delta/"
        fi
    done
}

rf_val() {
    for h in $HORIZONS; do
        local run; run="$(rf_run "$h")"
        run_stage rf_val "$h" "$run/validation_predictions/_SUCCESS" \
            scripts/export_rf_validation.py "$run" --horizon "$h"
    done
}

rf_final() {
    for h in $HORIZONS; do
        local run; run="$(rf_run "$h")"
        run_stage rf_final "$h" "$run/final_train_val/manifest.json" \
            scripts/finalize_rf.py "$run" --horizon "$h"
        if [[ $PLAN -eq 0 && -f "$run/final_train_val/manifest.json" ]]; then
            mkdir -p "$RESULTS/rf/h$h-strict-delta"
            cp "$run/final_train_val/manifest.json" "$RESULTS/rf/h$h-strict-delta/final_manifest.json"
        fi
    done
}

prediction_folders() {
    # Baselines are in HDFS; the forest's predictions are on disk, hence file://.
    # Both carry persistence rows from the same feature table: evaluate.py drops the repeats.
    predictions=()
    for h in $HORIZONS; do
        local run; run="$(rf_run "$h")"
        predictions+=("$BASE/$TAG/baselines_h$h"
                      "file://$run/validation_predictions"
                      "file://$run/final_train_val/predictions")
    done
    # shellcheck disable=SC2206   # a space-separated list, split on purpose
    [[ -n "${EXTRA_PREDICTIONS:-}" ]] && predictions+=($EXTRA_PREDICTIONS)
    return 0
}

check() {
    # Not a pipeline step: counts bad predictions per folder, model, horizon and group.
    prediction_folders
    echo "+ ${SUBMIT[*]} pipeline/jobs/check_predictions.py ${predictions[*]}"
    [[ $PLAN -eq 1 ]] || "${SUBMIT[@]}" pipeline/jobs/check_predictions.py "${predictions[@]}"
}

evaluate() {
    prediction_folders
    run_stage evaluate "" "$RESULTS/eval/test_metrics.csv" \
        scripts/evaluate.py "$RESULTS/eval" "${predictions[@]}" --main "$MAIN_MODEL"
}

echo "region $REGION   horizons: $HORIZONS   tag: $TAG   refit: $REFIT   code: $CODE_VERSION"
echo "ingest  $INGEST"
echo "daily   $DAILY_WIDE"
echo "hdfs    $BASE   (this run's predictions: $BASE/$TAG)"
echo "forest  $RF_DIR"
echo "disk    $RESULTS"
echo

case "$STAGE" in
    clean)      clean ;;
    features)   features ;;
    baselines)  baselines ;;
    rf_grid)    rf_grid ;;
    rf_val)     rf_val ;;
    rf_final)   rf_final ;;
    rf)         rf_grid; rf_val; rf_final ;;
    evaluate)   evaluate ;;
    check)      check ;;
    all|plan)   clean; features; baselines; rf_grid; rf_val; rf_final; evaluate ;;
    *)  echo "error: unknown stage '$STAGE' (clean features baselines rf_grid rf_val rf_final rf evaluate check all plan)" >&2; exit 2 ;;
esac

if [[ $PLAN -eq 0 ]]; then
    echo
    echo "Done. Results are in $RESULTS"
fi
