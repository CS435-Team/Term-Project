#!/usr/bin/env bash
# Reproduce one measured stage; input preparation is not timed here.
set -euo pipefail
if [[ $# != 3 ]]; then
  echo "Usage: $0 YEARS EXECUTORS ingest|daily (YEARS=1/5/10, EXECUTORS=1/2/4)" >&2
  exit 2
fi
years=$1; executors=$2; stage=$3
case "$years" in
  1) start=2025-12-01 ;;
  5) start=2021-12-01 ;;
  10) start=2016-12-01 ;;
  *) echo 'YEARS must be 1, 5 or 10' >&2; exit 2 ;;
esac
case "$executors" in 1|2|4) ;; *) echo 'EXECUTORS must be 1, 2 or 4' >&2; exit 2 ;; esac
case "$stage" in ingest|daily) ;; *) echo 'Stage must be ingest or daily' >&2; exit 2 ;; esac
repo=$(cd "$(dirname "$0")/.." && pwd)
scaling_root=${SCALING_ROOT:-"$HOME/cs435-scaling"}
spark_master=${SPARK_MASTER:-spark://helena.cs.colostate.edu:30136}
export PYSPARK_PYTHON=${PYSPARK_PYTHON:-"$HOME/venvs/cs435-project/bin/python"}
export PYSPARK_DRIVER_PYTHON=${PYSPARK_DRIVER_PYTHON:-"$PYSPARK_PYTHON"}
prefix="$scaling_root/runs/${years}year-e${executors}"
output="$prefix-$stage"
[[ ! -e "$output" ]] || { echo "Refusing existing output: $output" >&2; exit 1; }
submit=(spark-submit --master "$spark_master" --deploy-mode client --driver-memory 4g
  --executor-memory 2g --executor-cores 1 --conf "spark.cores.max=$executors"
  --conf spark.dynamicAllocation.enabled=false --conf spark.sql.shuffle.partitions=16)
if [[ "$stage" == ingest ]]; then
  input="$scaling_root/inputs/${years}year"
  [[ -d "$input" ]] || { echo "Missing prefiltered input: $input" >&2; exit 1; }
  "${submit[@]}" "$repo/parse_raw_spark.py" --input-root "file://$input" \
    --output "file://$output" --networks SNOTEL USCRN --min-partitions 16 \
    --start-date "$start" --end-date 2026-11-30 --shared-file-system
else
  [[ -f "$prefix-ingest/run_summary/_SUCCESS" ]] || { echo 'Ingestion must finish first' >&2; exit 1; }
  "${submit[@]}" "$repo/clean_daily_spark.py" --input "file://$prefix-ingest/measurements" \
    --output "file://$output" --sensor-policy concatenate
fi
