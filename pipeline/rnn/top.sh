#!/usr/bin/env bash
# Run on the GPU box: train the sweep's best settings in full (refit, test predictions),
# each into its own run folder, so they can be compared on the test groups.
#
#   bash top.sh REGION [HORIZON...]          horizons default to 1 3 7
#
# Writes ../runs/REGION_<name>/ per setting below; the untuned one goes to ../runs/REGION.
# Finished horizons are skipped, so models that already exist cost nothing.
# Then compare them with jobs/compare.py. RNN_ROOT: as in run.sh.
#
# The settings were ranked on Colorado's validation stations. Their test scores are for
# reporting side by side, not for choosing again.
set -euo pipefail

if [[ $# -lt 1 ]]; then sed -n '2,12p' "${BASH_SOURCE[0]}" >&2; exit 2; fi
REGION="$1"; shift
CODE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${RNN_ROOT:-$(dirname "$CODE_DIR")}"

# run folder suffix | options for train.py        (sweep name; mean rank over 1, 3, 7 days)
SETTINGS=(
    "|"                                                      # baseline (untuned)       9.0
    "tuned|--no-static --loss mae"                           # no_static_mae            1.0
    "tuned_dropout|--no-static --loss mae --dropout 0.2"     # no_static_mae_dropout02  2.0
    "nostatic_dropout|--no-static --dropout 0.2"             # no_static_dropout02      4.0
    "nostatic|--no-static"                                   # no_static                4.3
    "mae|--loss mae"                                         # mae_loss                 4.3
)

for setting in "${SETTINGS[@]}"; do
    suffix="${setting%%|*}"; options="${setting#*|}"
    echo; echo "######## ${suffix:-untuned}  (${options:-defaults})"
    RUNS="$ROOT/runs/$REGION${suffix:+_$suffix}" TRAIN_OPTS="$options" bash "$CODE_DIR/run.sh" "$REGION" "$@"
done
echo; echo "all done. Runs are in $ROOT/runs/"
