#!/usr/bin/env bash
# Run on the GPU machine: train the GRU and write its predictions, one horizon at a time.
#
#   bash run.sh REGION [HORIZON ...]        e.g.  bash run.sh colorado 1      (default: 1 3 7)
#
# Needs to exist already:
#   ../.venv                          from setup_env.sh
#   ../data/REGION/rnn_daily/         the export from pipeline/mvp.sh REGION rnn_export
#
# Writes ../runs/REGION/h<H>/: weights, log.csv, summary.json, gru_predictions_h<H>/.
# A horizon with predictions is skipped. One that is trained but not predicted gets the
# prediction step only. To train it again, remove ../runs/REGION/h<H> first.
#
# Settings (environment):
#   TRAIN_OPTS   options for train.py, e.g. TRAIN_OPTS="--seq-len 60 --hidden 128"
#   RUNS         output folder (default ../runs/REGION)
#   RNN_ROOT     the working folder that ".." means above (default: the folder holding this code)
set -euo pipefail

if [[ $# -lt 1 ]]; then sed -n '2,17p' "${BASH_SOURCE[0]}" >&2; exit 2; fi
REGION="$1"; shift
HORIZONS=("$@"); [[ ${#HORIZONS[@]} -eq 0 ]] && HORIZONS=(1 3 7)

CODE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${RNN_ROOT:-$(dirname "$CODE_DIR")}"
DATA="$ROOT/data/$REGION/rnn_daily"
RUNS="${RUNS:-$ROOT/runs/$REGION}"

[[ -d "$ROOT/.venv" ]] || { echo "error: no environment at $ROOT/.venv; run setup_env.sh first" >&2; exit 1; }
[[ -d "$DATA" ]] || { echo "error: no data at $DATA; copy the rnn_daily export there (see pipeline/README.md)" >&2; exit 1; }
# shellcheck disable=SC1091
source "$ROOT/.venv/bin/activate"
cd "$CODE_DIR"
mkdir -p "$RUNS"

echo "region    $REGION   horizons ${HORIZONS[*]}"
echo "data      $DATA  ($(find "$DATA" -name '*.parquet' | wc -l) Parquet file, $(du -sh "$DATA" | cut -f1))"
echo "runs      $RUNS"
echo "python    $(python --version 2>&1)   options: ${TRAIN_OPTS:-defaults}"
python -c 'import torch; print("device   ", torch.cuda.get_device_name(0) if torch.cuda.is_available() else "CPU (no GPU visible to PyTorch)")'

for h in "${HORIZONS[@]}"; do
    echo
    if [[ -d "$RUNS/h$h/gru_predictions_h$h" ]]; then echo "== h$h: skip, predictions exist"; continue; fi
    if [[ -f "$RUNS/h$h/summary.json" ]]; then
        echo "== h$h: already trained, predicting only"
    else
        echo "== h$h: training (log: $RUNS/train_h$h.log)"
        started=$(date +%s)
        # shellcheck disable=SC2086   # TRAIN_OPTS is meant to be split into words
        python jobs/train.py "$DATA" "$RUNS" --horizon "$h" ${TRAIN_OPTS:-} 2>&1 | tee "$RUNS/train_h$h.log"
        echo "== h$h: trained in $(( $(date +%s) - started )) s"
        echo "-- summary"; cat "$RUNS/h$h/summary.json"; echo
    fi
    echo "== h$h: predicting"
    python jobs/predict.py "$DATA" "$RUNS" --horizon "$h" 2>&1 | tee "$RUNS/predict_h$h.log"
done
echo
echo "done. Runs are in $RUNS"
