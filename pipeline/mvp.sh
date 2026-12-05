#!/usr/bin/env bash
# The mvp pipeline for one region: ingest -> preprocess -> baseline -> random_forest.
# Run on the cluster's master node, from anywhere.
#
#   pipeline/mvp.sh REGION STEP
#
# Separate from the team pipeline (run.sh): the two share only the raw files and
# splits/stations.json. This one writes to its own folders:
#   $HDFS_ROOT/mvp/<region>/     hourly table, daily table, features, predictions
#   results/<region>/mvp/        tables, run records, logs, steps.csv (seconds per step)
#
# Steps:
#   ingest          parse_raw_spark.py          raw .stm files -> ingest/ (the team's parser, unchanged)
#   preprocess      pipeline/jobs/preprocess.py      hourly -> daily_wide, features_h<H>
#   baseline        pipeline/jobs/baseline.py        persistence, climatology, linear, Huber
#   random_forest   pipeline/jobs/random_forest.py   grid, refit, predictions; filled lags (model "rf")
#   all             the four steps above
#   plan            print what 'all' would run or skip; runs nothing
# Not part of 'all':
#   rf_strict       the forest with exact lags only (model "rf_strict")
#   rf_no_static    the forest without station attributes (model "rf_no_static")
#   rnn_export      pipeline/rnn/jobs/export.py      the small table for the GPU box
#   rnn_spark       pipeline/rnn/jobs/train_spark.py the GRU trained on the executors (model "gru_spark");
#                                               needs rnn_export, and torch in the executors' Python
#   evaluate        scripts/evaluate.py         every model present, scored on the days all of
#                                               them predicted -> results/<region>/mvp/eval/
#                                               Never skipped: rerun it when a model is added.
#
# A step whose output is complete is skipped. Half-written output stops the run and prints
# the command that removes it.
#
# Settings (environment):
#   HORIZONS          default "1 3 7"
#   REFIT             default 1: refit the chosen settings on train + validation for the test groups
#   RNN_PROCESSES     default 4: training processes for rnn_spark, one executor slot each
#   TRAIN_OPTS        options for the GRU in rnn_spark, e.g. "--loss mae --no-static"
#   SAVE_MODEL        default 0. 1 keeps each fitted forest under the region's HDFS folder as
#                     <variant>_model_h<H> and lists its splits in results (<variant>_splits.csv)
#   RAW               default $HDFS_ROOT/<region>/raw   (holds NETWORK/STATION/*.stm)
#   NETWORKS          default "SNOTEL USCRN"
#   START_DATE, END_DATE   inclusive; default 2016-12-01 to 2026-11-30 (ten years); "" = no limit.
#                     Applied in ingest and again in preprocess, so an existing hourly table
#                     is cut to the same window.
#   INGEST            an existing hourly table to read instead of ingesting. Without it, a region
#                     with no raw files on HDFS uses $HDFS_ROOT/<region>/measurements.
#   EVAL_SETS         what 'evaluate' scores, default "baseline rf gru": name N means the folders
#                     N_predictions_h<H>; missing ones are left out. Adding rf_strict shrinks
#                     the shared days to those with exact lags.
#   MAIN_MODEL        the model hypotheses.txt is about (default rf; e.g. gru, huber)
#   EVAL_NAME         output folder under results/<region>/mvp/ (default eval)
#   HDFS_ROOT         default hdfs:///ismn
#   DRIVER_MEMORY     default 4g        EXECUTOR_MEMORY   default 2g
#   SPARK_OPTS        extra spark-submit options
set -euo pipefail

if [[ $# -ne 2 ]]; then
    sed -n '2,53p' "${BASH_SOURCE[0]}" >&2
    exit 2
fi
REGION="$1"
STEP="$2"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CODE_ROOT="$(dirname "$SCRIPT_DIR")"
cd "$CODE_ROOT"
PROJECT_CONFIG="${PROJECT_CONFIG:-$CODE_ROOT/local/project.env}"
if [[ -f "$PROJECT_CONFIG" ]]; then
    set -a
    source "$PROJECT_CONFIG"
    set +a
elif [[ -n "${PROJECT_CONFIG_REQUIRED:-}" ]]; then
    echo "Missing config: $PROJECT_CONFIG" >&2
    exit 1
fi

HORIZONS="${HORIZONS:-1 3 7}"
HDFS_ROOT="${HDFS_ROOT:-hdfs:///ismn}"
DATA="$HDFS_ROOT/mvp/$REGION"
RESULTS="$CODE_ROOT/results/$REGION/mvp"
PLAN=0
[[ "$STEP" == plan ]] && PLAN=1

exists() { hdfs dfs -test -e "$1" 2>/dev/null; }

RAW="${RAW:-$HDFS_ROOT/$REGION/raw}"
NETWORKS="${NETWORKS:-SNOTEL USCRN}"
EVAL_SETS="${EVAL_SETS:-baseline rf gru}"
EVAL_NAME="${EVAL_NAME:-eval}"
# "-" not ":-": an empty value is kept and means no limit.
START_DATE="${START_DATE-2016-12-01}"
END_DATE="${END_DATE-2026-11-30}"
# Where the hourly table comes from, first match wins:
#   1. INGEST, if set
#   2. our own ingest (already built, or RAW is on HDFS to build it from)
#   3. the region's existing hourly table, when there are no raw files on HDFS
OWN_INGEST=1
INGEST_WHY="our own ingest of $RAW"
if [[ -n "${INGEST:-}" ]]; then
    OWN_INGEST=0; INGEST_WHY="INGEST is set"
elif ! exists "$DATA/ingest" && ! exists "$RAW" && exists "$HDFS_ROOT/$REGION/measurements"; then
    OWN_INGEST=0; INGEST="$HDFS_ROOT/$REGION"
    INGEST_WHY="no raw files at $RAW, so the existing hourly table is used"
fi
INGEST="${INGEST:-$DATA/ingest}"

SUBMIT=(spark-submit
    --driver-memory "${DRIVER_MEMORY:-4g}"
    --executor-memory "${EXECUTOR_MEMORY:-2g}")
# shellcheck disable=SC2206   # SPARK_OPTS is meant to be split into words
[[ -n "${SPARK_OPTS:-}" ]] && SUBMIT+=($SPARK_OPTS)

# Runs one spark-submit. Its output goes to logs/<step>_<start time>.log, and steps.csv gets
# a line with the wall-clock seconds (start-up included). Steps run on different days all
# land in the same steps.csv.
timed() {    # timed NAME COMMAND...
    local name="$1"; shift
    mkdir -p "$RESULTS/logs"
    [[ -f "$RESULTS/steps.csv" ]] || echo "started_utc,region,step,status,seconds,executor_memory,code_version" > "$RESULTS/steps.csv"
    local started status=ok; started=$(date +%s)
    # One log per attempt, so a rerun never overwrites the output of an earlier one.
    local log; log="$RESULTS/logs/${name}_$(date -u -d "@$started" +%Y%m%dT%H%M%SZ).log"
    echo "log: $log"
    "$@" 2>&1 | tee "$log" || status=failed
    echo "$(date -u -d "@$started" +%FT%TZ),$REGION,$name,$status,$(( $(date +%s) - started )),${EXECUTOR_MEMORY:-2g},$(head -1 .code_version 2>/dev/null || echo unknown)" >> "$RESULTS/steps.csv"
    echo "$name: $status in $(( $(date +%s) - started )) s"
    [[ $status == ok ]]
}

# shellcheck disable=SC2086   # HORIZONS is a space-separated list, split on purpose
run_step() {    # run_step NAME OUTPUT_PREFIX SCRIPT ARGS...
    local name="$1" prefix="$2"; shift 2
    local finished=0 started=0 leftovers=()
    for h in $HORIZONS; do
        if exists "$prefix$h/_SUCCESS"; then finished=$((finished + 1)); fi
        if exists "$prefix$h"; then started=$((started + 1)); leftovers+=("$prefix$h"); fi
    done
    local wanted; wanted=$(wc -w <<< "$HORIZONS")
    if [[ $finished -eq $wanted ]]; then
        echo "skip $name: output is complete"
        return 0
    fi
    if [[ $started -gt 0 ]]; then
        echo "stop: $name has unfinished or partial output. To redo it:" >&2
        echo "  hdfs dfs -rm -r ${leftovers[*]}" >&2
        [[ "$name" == preprocess ]] && echo "  (and $DATA/daily_wide if it exists)" >&2
        [[ $PLAN -eq 1 ]] && return 0
        exit 1
    fi
    echo "+ ${SUBMIT[*]} $*"
    [[ $PLAN -eq 1 ]] && return 0
    timed "$name" "${SUBMIT[@]}" "$@"
}

# shellcheck disable=SC2086   # NETWORKS is a space-separated list, split on purpose
ingest() {
    if [[ $OWN_INGEST -eq 0 ]]; then echo "skip ingest: $INGEST_WHY"; return 0; fi
    if exists "$INGEST/run_summary/_SUCCESS"; then echo "skip ingest: output is complete"; return 0; fi
    if exists "$INGEST"; then
        echo "stop: ingest has unfinished output. To redo it:" >&2
        echo "  hdfs dfs -rm -r $INGEST" >&2
        [[ $PLAN -eq 1 ]] && return 0
        exit 1
    fi
    local dates=()
    [[ -n "$START_DATE" ]] && dates+=(--start-date "$START_DATE")
    [[ -n "$END_DATE" ]] && dates+=(--end-date "$END_DATE")
    local job=(src/ingest.py --input-root "$RAW" --networks $NETWORKS --output "$INGEST"
               --min-partitions 24 "${dates[@]}")
    echo "+ ${SUBMIT[*]} ${job[*]}"
    [[ $PLAN -eq 1 ]] && return 0
    exists "$RAW" || { echo "error: no raw files at $RAW (upload them, or set INGEST)" >&2; exit 1; }
    for network in $NETWORKS; do
        exists "$RAW/$network" && continue
        echo "error: $RAW has no $network folder. It should hold NETWORK/STATION/*.stm. It holds:" >&2
        hdfs dfs -ls "$RAW" | head -15 >&2
        echo "If the networks are one level down, point RAW at that folder: RAW=$RAW/<folder> $0 $REGION ingest" >&2
        exit 1
    done
    timed ingest "${SUBMIT[@]}" "${job[@]}"
}

preprocess() {
    local dates=()
    [[ -n "$START_DATE" ]] && dates+=(--start-date "$START_DATE")
    [[ -n "$END_DATE" ]] && dates+=(--end-date "$END_DATE")
    run_step preprocess "$DATA/features_h" \
        src/preprocess.py "$INGEST" "$DATA" "$RESULTS" --horizons $HORIZONS "${dates[@]}"
}
baseline() {
    local refit=(); [[ "${REFIT:-1}" == 1 ]] && refit=(--refit-on-val)
    run_step baseline "$DATA/baseline_predictions_h" \
        src/train_baselines.py "$DATA" "$RESULTS" --horizons $HORIZONS "${refit[@]}"
}
forest() {    # forest STEP_NAME VARIANT [options for random_forest.py...]
    local name="$1" variant="$2"; shift 2
    local refit=(); [[ "${REFIT:-1}" == 1 ]] || refit=(--no-refit)
    local keep=(); [[ "${SAVE_MODEL:-0}" == 1 ]] && keep=(--save-model)
    run_step "$name" "$DATA/${variant}_predictions_h" \
        src/train_rf.py "$DATA" "$RESULTS" --horizons $HORIZONS --trees ${RF_TREES:-50 100 200} --depths ${RF_DEPTHS:-5 10 15} --max-memory-mb "${RF_MAX_MEMORY_MB:-256}" "${refit[@]}" "${keep[@]}" "$@"
}
random_forest() { forest random_forest rf; }                         # filled lags, the default
rf_strict()     { forest rf_strict rf_strict --lag-policy strict; }
rf_no_static()  { forest rf_no_static rf_no_static --no-static; }
# shellcheck disable=SC2086   # the lists are space-separated, split on purpose
evaluate() {
    # The team's scripts/evaluate.py scores our prediction folders together, on the days
    # every model predicted. Never skipped: it is rerun whenever a model is added.
    local folders=() found=""
    for set in $EVAL_SETS; do
        for h in $HORIZONS; do
            if exists "$DATA/${set}_predictions_h$h/_SUCCESS" || exists "$DATA/${set}_predictions_h$h/part-0.parquet"; then
                folders+=("$DATA/${set}_predictions_h$h"); found+=" ${set}:h$h"
            fi
        done
    done
    echo "scoring together:$found"
    if [[ ${#folders[@]} -eq 0 ]]; then echo "stop: no prediction folders under $DATA" >&2; [[ $PLAN -eq 1 ]] && return 0; exit 1; fi
    local options=(--main "${MAIN_MODEL:-rf}")
    [[ " $EVAL_SETS " == *" rf_no_static "* ]] && options+=(--ablation rf_no_static)
    echo "+ ${SUBMIT[*]} src/evaluate.py $RESULTS/$EVAL_NAME ${folders[*]} ${options[*]}"
    [[ $PLAN -eq 1 ]] && return 0
    timed evaluate "${SUBMIT[@]}" src/evaluate.py "$RESULTS/$EVAL_NAME" "${folders[@]}" "${options[@]}"
}

# shellcheck disable=SC2086   # HORIZONS and TRAIN_OPTS are space-separated lists, split on purpose
rnn_spark() {
    run_step rnn_spark "$DATA/gru_spark_predictions_h" \
        pipeline/rnn/jobs/train_spark.py "$DATA" "$RESULTS/gru_spark" --horizons $HORIZONS \
        --processes "${RNN_PROCESSES:-4}" ${TRAIN_OPTS:-}
}

rnn_export() {
    if exists "$DATA/rnn_daily/_SUCCESS"; then echo "skip rnn_export: output is complete"; return 0; fi
    echo "+ ${SUBMIT[*]} pipeline/rnn/jobs/export.py $INGEST $DATA"
    [[ $PLAN -eq 1 ]] && return 0
    timed rnn_export "${SUBMIT[@]}" pipeline/rnn/jobs/export.py "$INGEST" "$DATA"
}

echo "region $REGION"
echo "hourly $INGEST   <- $INGEST_WHY"
echo "       (dates kept: ${START_DATE:-all} to ${END_DATE:-all})"
echo "data   $DATA"
echo "tables $RESULTS"
case "$STEP" in
    ingest)        ingest ;;
    preprocess)    preprocess ;;
    baseline)      baseline ;;
    random_forest) random_forest ;;
    rf_strict)     rf_strict ;;
    rf_no_static)  rf_no_static ;;
    rnn_export)    rnn_export ;;
    rnn_spark)     rnn_spark ;;
    evaluate)      evaluate ;;
    all|plan)      ingest; preprocess; baseline; random_forest ;;
    *) echo "error: unknown step '$STEP' (ingest preprocess baseline random_forest rf_strict rf_no_static rnn_export rnn_spark evaluate all plan)" >&2; exit 2 ;;
esac
