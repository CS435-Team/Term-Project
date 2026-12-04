#!/usr/bin/env bash
# Run on the GPU box: try several GRU settings, a few seeds each, and rank them by
# validation MAE. Validation only: no refit and no test predictions, so nothing here can
# leak into the test results.
#
#   bash sweep.sh REGION HORIZON        e.g.  bash sweep.sh colorado 1
#
# Needs ../.venv and ../data/REGION/rnn_daily/ (as run.sh does).
# Writes ../sweeps/REGION/h<H>/<setting>_s<seed>/ and summary.csv, and prints one line per
# setting: mean and spread of validation MAE over the seeds. A setting only beats another
# if the gap is clearly larger than that spread.
#
# Finished runs are skipped on a rerun. Edit SETTINGS below to change what is tried.
#
# Settings (environment):
#   SEEDS     default "435 436 437"
#   RNN_ROOT  as in run.sh
set -euo pipefail

if [[ $# -ne 2 ]]; then sed -n '2,17p' "${BASH_SOURCE[0]}" >&2; exit 2; fi
REGION="$1"; H="$2"
SEEDS="${SEEDS:-435 436 437}"

# name | options for train.py
SETTINGS=(
    "baseline|"
    "dropout02|--dropout 0.2"
    "dropout04|--dropout 0.4"
    "decay1e-3|--weight-decay 1e-3"
    "decay1e-2|--weight-decay 1e-2"
    "no_static|--no-static"
    "no_static_dropout02|--no-static --dropout 0.2"
    "hidden128_dropout03|--hidden 128 --dropout 0.3"
    "seq60|--seq-len 60"
    "mae_loss|--loss mae"
    # the two changes that helped most, together
    "no_static_mae|--no-static --loss mae"
    "no_static_mae_dropout02|--no-static --loss mae --dropout 0.2"
)

CODE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${RNN_ROOT:-$(dirname "$CODE_DIR")}"
DATA="$ROOT/data/$REGION/rnn_daily"
OUT="$ROOT/sweeps/$REGION/h$H"
[[ -d "$DATA" ]] || { echo "error: no data at $DATA" >&2; exit 1; }
# shellcheck disable=SC1091
source "$ROOT/.venv/bin/activate"
cd "$CODE_DIR"
mkdir -p "$OUT"

for setting in "${SETTINGS[@]}"; do
    name="${setting%%|*}"; options="${setting#*|}"
    for seed in $SEEDS; do
        run="$OUT/${name}_s$seed"
        if [[ -f "$run/h$H/summary.json" ]]; then continue; fi
        rm -rf "$run"                               # a half-finished run from an earlier stop
        echo "== $name  seed $seed  ($options)"
        # shellcheck disable=SC2086   # options are meant to be split into words
        python jobs/train.py "$DATA" "$run" --horizon "$H" --seed "$seed" --no-refit $options | tail -1
    done
done

python - "$OUT" "$H" <<'PY'
import json, sys
from pathlib import Path
import numpy as np
out, horizon = Path(sys.argv[1]), sys.argv[2]
by_setting = {}
for path in sorted(out.glob(f"*_s*/h{horizon}/summary.json")):
    summary = json.loads(path.read_text())
    by_setting.setdefault(path.parts[-3].rsplit("_s", 1)[0], []).append(summary)
rows = []
for name, runs in by_setting.items():
    mae = np.array([r["val_mae"] for r in runs])
    skill = np.array([r["skill_vs_persistence"] for r in runs])
    rows.append((mae.mean(), name, len(runs), mae.std(), mae.min(), mae.max(), skill.mean(),
                 np.mean([r["best_epoch"] for r in runs])))
print(f"\nvalidation, horizon {horizon} (persistence MAE {runs[0]['persistence_val_mae']:.5f}); best first")
print(f"{'setting':24} {'seeds':>5} {'mean MAE':>9} {'spread':>8} {'min':>8} {'max':>8} {'skill':>7} {'epochs':>6}")
lines = ["setting,seeds,mean_val_mae,std,min,max,mean_skill,mean_best_epoch"]
for mean, name, n, std, low, high, skill, epochs in sorted(rows):
    print(f"{name:24} {n:>5} {mean:9.5f} {std:8.5f} {low:8.5f} {high:8.5f} {skill:+7.1%} {epochs:6.1f}")
    lines.append(f"{name},{n},{mean:.6f},{std:.6f},{low:.6f},{high:.6f},{skill:.4f},{epochs:.1f}")
(out / "summary.csv").write_text("\n".join(lines) + "\n")
print(f"\nwrote {out / 'summary.csv'}")
PY
