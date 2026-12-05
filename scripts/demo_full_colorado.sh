#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ $# -ne 2 ]]; then
    echo "Usage: bash scripts/demo_full_colorado.sh COLORADO_RAW_ROOT NEW_OUTPUT_DIRECTORY"
    exit 2
fi
RAW_SOURCE="$(cd "$1" && pwd)"
[[ ! -e "$2" ]] || { echo "Output already exists: $2" >&2; exit 1; }
mkdir -p "$2"
OUT="$(cd "$2" && pwd)"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$(command -v python)}"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
exec > >(tee "$OUT/demo.log") 2>&1
started=$SECONDS
cat > "$OUT/project.env" <<EOF
RAW_SOURCE="$RAW_SOURCE"
OUT="$OUT"
HORIZONS="1"
RF_TREES="10"
RF_DEPTHS="3"
MOISTURE_MAX=0.6
TEMPERATURE_MIN=-60
TEMPERATURE_MAX=60
MIN_HOURS=20
FILL_REACH_DAYS=3
EOF
set -a
source "$OUT/project.env"
set +a
"$PYSPARK_PYTHON" - <<'PY'
import os
import shutil
from pathlib import Path
source = Path(os.environ["RAW_SOURCE"])
target = Path(os.environ["OUT"]) / "raw"
rows = 0
for network in ("SNOTEL", "USCRN"):
    for station in sorted((source / network).iterdir()):
        if not station.is_dir():
            continue
        dest = target / network / station.name
        dest.mkdir(parents=True)
        for src in sorted(station.glob("*.stm")):
            with src.open() as inp, (dest / src.name).open("x") as out:
                out.write(next(inp))
                for line in inp:
                    if line.startswith(("2025/07/", "2026/07/")):
                        out.write(line)
                        rows += 1
        for src in station.glob("*_static_variables.csv"):
            shutil.copyfile(src, dest / src.name)
assert rows > 0
print(f"Prepared real Colorado July 2025/2026 sample: {rows:,} measurements")
PY
SUBMIT=(spark-submit --master 'local[2]' --driver-memory 4g
        --conf spark.sql.shuffle.partitions=4)
cd "$ROOT"
DATA="file://$OUT/data"
"${SUBMIT[@]}" src/ingest.py --input-root "file://$OUT/raw" \
    --output "$DATA/ingest" --networks SNOTEL USCRN --min-partitions 4 \
    --start-date 2025-07-01 --end-date 2026-07-31
"${SUBMIT[@]}" src/preprocess.py "$DATA/ingest" "$DATA" "$OUT/results" \
    --horizons $HORIZONS --start-date 2025-07-01 --end-date 2026-07-31
"${SUBMIT[@]}" src/train_baselines.py "$DATA" "$OUT/results" \
    --horizons $HORIZONS --refit-on-val
"${SUBMIT[@]}" src/train_rf.py "$DATA" "$OUT/results" \
    --horizons $HORIZONS --trees $RF_TREES --depths $RF_DEPTHS --save-model
"${SUBMIT[@]}" src/evaluate.py "$OUT/results/eval" \
    "$DATA/baseline_predictions_h1" "$DATA/rf_predictions_h1" --main rf
[[ -s "$OUT/results/eval/test_metrics.csv" ]] || {
    echo "Missing evaluation metrics" >&2; exit 1;
}
printf 'PASS: full real-data Colorado demo; elapsed_seconds=%s\n' \
    "$((SECONDS-started))" | tee "$OUT/demo-status.txt"
