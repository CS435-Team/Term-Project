#!/usr/bin/env bash
# Run on the GPU box, once: makes the Python environment for the GRU scripts.
#
#   bash setup_env.sh
#
# Creates ../.venv with PyTorch, NumPy, pandas and pyarrow, and checks PyTorch can use the
# GPU. Safe to run again: it reuses the environment and only replaces PyTorch if the
# installed one cannot see the GPU.
#
# Picking the PyTorch build: the newest PyTorch is built for a newer CUDA than an older
# NVIDIA driver supports, and then refuses the GPU ("driver too old"). So this reads the
# driver's CUDA version from nvidia-smi and tries the builds for that CUDA series, closest
# first, until one sees the GPU.
#
# Settings (environment):
#   PYTHON           the Python to build from (default python3; needs 3.10 or newer)
#   TORCH_INDEX_URL  skip the picking and install PyTorch from this index, e.g.
#                    https://download.pytorch.org/whl/cu124
#   RNN_ROOT         where .venv goes (default: the folder holding this code); see run.sh
set -euo pipefail

CODE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="${RNN_ROOT:-$(dirname "$CODE_DIR")}/.venv"
PYTHON="${PYTHON:-python3}"
WHEELS=https://download.pytorch.org/whl

step() { echo; echo "== $*"; }
gpu_works() { python -W ignore -c 'import torch, sys; sys.exit(0 if torch.cuda.is_available() else 1)' 2>/dev/null; }
install_torch() {    # install_torch [INDEX_URL]; replaces whatever is there
    pip uninstall --yes --quiet torch 2>/dev/null || true
    if [[ -n "${1:-}" ]]; then pip install --progress-bar on torch --index-url "$1"
    else pip install --progress-bar on torch
    fi
}

step "Python: $(command -v "$PYTHON")  $("$PYTHON" --version 2>&1)"
"$PYTHON" -c 'import sys; assert sys.version_info >= (3, 10), "need Python 3.10 or newer, found " + sys.version.split()[0]'

step "GPU driver"
nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader 2>/dev/null \
    || echo "nvidia-smi not found, or it sees no GPU"
# The nvidia-smi banner says e.g. "CUDA Version: 12.4": the newest CUDA this driver supports.
DRIVER_CUDA="$(nvidia-smi 2>/dev/null | grep -o 'CUDA Version: [0-9]*\.[0-9]*' | grep -o '[0-9]*\.[0-9]*' || true)"
echo "driver supports CUDA: ${DRIVER_CUDA:-unknown}"

if [[ -d "$VENV" ]]; then step "reusing the environment at $VENV"
else step "creating the environment at $VENV"; "$PYTHON" -m venv "$VENV"
fi
# shellcheck disable=SC1091
source "$VENV/bin/activate"
pip install --quiet --upgrade pip

# Which PyTorch builds to try, in order.
CANDIDATES=()
if [[ -n "${TORCH_INDEX_URL:-}" ]]; then
    CANDIDATES=("$TORCH_INDEX_URL")
elif [[ -n "$DRIVER_CUDA" ]]; then
    major="${DRIVER_CUDA%%.*}"; minor="${DRIVER_CUDA##*.}"
    case "$major" in
        11) builds=(118) ;;
        12) builds=(128 126 124 121) ;;
        *)  builds=() ;;                   # 13 and newer: the default build is the right one
    esac
    # Builds no newer than the driver first (newest of those first), then the newer ones:
    # within one CUDA series a newer build usually runs on an older driver too.
    for b in "${builds[@]}"; do [[ $b -le $((major * 10 + minor)) ]] && CANDIDATES+=("$WHEELS/cu$b"); done
    for b in "${builds[@]}"; do [[ $b -gt $((major * 10 + minor)) ]] && CANDIDATES+=("$WHEELS/cu$b"); done
    [[ ${#builds[@]} -eq 0 ]] && CANDIDATES=("")
else
    CANDIDATES=("")                        # no driver seen: the default build
fi

if gpu_works; then
    step "PyTorch already installed and it sees the GPU; leaving it alone"
else
    for index in "${CANDIDATES[@]}"; do
        step "installing PyTorch from ${index:-the default index} (a large download: 1 to 3 GB)"
        if ! install_torch "$index"; then
            echo "   no PyTorch there for this Python; trying the next build"
            continue
        fi
        if gpu_works; then echo "   this build sees the GPU"; break; fi
        echo "   installed, but it does not see the GPU; trying the next build"
    done
fi
python -c 'import torch' 2>/dev/null || { step "no GPU build could be installed; installing the default one (CPU only here)"; install_torch ""; }

step "installing numpy, pandas, pyarrow"
pip install --progress-bar on numpy pandas pyarrow

step "check"
python - <<'PY'
import numpy, pandas, pyarrow, torch
print("torch", torch.__version__, "| numpy", numpy.__version__, "| pandas", pandas.__version__,
      "| pyarrow", pyarrow.__version__)
if torch.cuda.is_available():
    print("GPU: yes,", torch.cuda.get_device_name(0))
else:
    print("GPU: no. Training would run on the CPU. Paste this whole output if a GPU is expected.")
PY
echo "environment: $VENV"
echo "next: bash $CODE_DIR/run.sh REGION 1"
