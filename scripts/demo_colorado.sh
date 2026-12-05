#!/usr/bin/env bash
# Small local-mode smoke demo, not a model benchmark or final-score reproduction.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ $# -gt 1 || "${1:-}" == --help ]]; then
    echo "Usage: bash scripts/demo_colorado.sh [NEW_OUTPUT_DIRECTORY]"
    echo "Requires Spark 4.1.1, Java 17+, and Python; runs with local[2]."
    exit 0
fi
SUBMIT="${SPARK_SUBMIT:-spark-submit}"
command -v "$SUBMIT" >/dev/null || { echo "spark-submit missing; set SPARK_SUBMIT or PATH" >&2; exit 1; }
OUT="${1:-$ROOT/local/demo-$(date -u +%Y%m%dT%H%M%SZ)}"
[[ ! -e "$OUT" ]] || { echo "Output already exists: $OUT (choose a new directory)" >&2; exit 1; }
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
started=$SECONDS
exec > >(tee "$OUT/demo.log") 2>&1
echo "Demo output: $OUT"
"$SUBMIT" --master 'local[2]' --driver-memory 2g     --conf spark.sql.shuffle.partitions=4 "$ROOT/parse_raw_spark.py"     --input-root "$ROOT/ismn_example" --networks SNOTEL USCRN     --start-date 2025-07-01 --end-date 2025-07-31     --min-partitions 4 --output "$OUT/ingest"
cat > "$OUT/verify_ingest.py" <<'VERIFY'
import json
import sys
from pathlib import Path
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Colorado-demo-verification").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
rows = spark.read.parquet((Path(sys.argv[1]) / "ingest/measurements").as_uri()).count()
stations = spark.read.parquet((Path(sys.argv[1]) / "ingest/station_locations").as_uri()).count()
assert rows > 0 and stations > 0, (rows, stations)
with open(sys.argv[1] + "/verification.json", "w") as f:
    json.dump(dict(measurement_rows=rows, station_rows=stations, spark_version=spark.version), f, indent=2)
spark.stop()
VERIFY
for item in measurements station_locations station_metadata run_summary; do
    [[ -f "$OUT/ingest/$item/_SUCCESS" ]] || { echo "Missing success marker: $item" >&2; exit 1; }
done
"$SUBMIT" --master 'local[2]' --driver-memory 1g "$OUT/verify_ingest.py" "$OUT"
printf 'PASS: nonempty Colorado ingestion; elapsed_seconds=%s\n' "$((SECONDS-started))" | tee "$OUT/demo-status.txt"
