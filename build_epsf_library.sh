#!/usr/bin/env bash
# ==============================================================================
# build_epsf_library.sh
#
# Build the global photutils ePSF library across Roman WFI detectors using
# MAST L4 catalogs, STPSF warm-starting, per-CCD diagnostic plots, and a full
# 18-detector WFI focal-plane ePSF mosaic.
#
# Supports both local workstations (--local, default) and SMDC compute nodes
# (--smdc).
# ==============================================================================

set -eo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPOS_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD_SCRIPT="${REPOS_DIR}/roman-epsf/src/roman_epsf/scripts/build_program_epsf.py"

ENV_MODE="local"
PID="1055"
FILTER="F146"
DETECTOR="all"
EXECUTION_PLAN="1"
WORKERS="6"
WORKER_BACKEND="process"
DATA_DIR=""
OUTPUT_DATA_DIR=""
ENV_FILE=""
PYTHON_BIN=""
EXTRA_ARGS=()

usage() {
    cat <<EOF
Usage: $(basename "$0") [options] [-- extra build_program_epsf.py args]

Options:
  --local                     Run with local paths (default).
  --smdc                      Run with SMDC paths, --mast-l2, and romcom_config.env.
  --env MODE                  Execution environment: 'local' (default) or 'smdc'.
  -p, --pid PID               Roman Program ID (default: 1055).
  -b, -f, --filter FILTER     WFI filter name (default: F146).
  -d, --detector SPEC         Detector(s): 'all', '2', '1-4', '1,2' (default: all).
  --execution-plan N          Execution plan number (default: 1).
  -j, --jobs, --workers N     Parallel detector workers (default: 6).
  --worker-backend BACKEND    'process' (default) or 'thread'.
  --data-dir DIR              Input data directory (local default: /Users/jimartin/Work/ROMAN/data/romcom;
                              SMDC default: /home/jimartin/romcom).
  --output-data-dir DIR       Output base directory (local default: <data-dir>;
                              SMDC default: /home/jimartin/romcom).
  --env-file FILE             Env file with MAST_API_TOKEN (SMDC default: /home/jimartin/trexs/env_config/romcom_config.env).
  --python BIN                Explicit Python executable path.
  -h, --help                  Show this help message.
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --local) ENV_MODE="local"; shift ;;
        --smdc) ENV_MODE="smdc"; shift ;;
        --env) ENV_MODE="$2"; shift 2 ;;
        --env=*) ENV_MODE="${1#*=}"; shift ;;
        -p|--pid) PID="$2"; shift 2 ;;
        -b|-f|--filter) FILTER="$2"; shift 2 ;;
        -d|--detector) DETECTOR="$2"; shift 2 ;;
        --execution-plan) EXECUTION_PLAN="$2"; shift 2 ;;
        -j|--jobs|--workers) WORKERS="$2"; shift 2 ;;
        --worker-backend) WORKER_BACKEND="$2"; shift 2 ;;
        --data-dir) DATA_DIR="$2"; shift 2 ;;
        --output-data-dir) OUTPUT_DATA_DIR="$2"; shift 2 ;;
        --env-file) ENV_FILE="$2"; shift 2 ;;
        --python) PYTHON_BIN="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        --) shift; EXTRA_ARGS+=("$@"); break ;;
        *) EXTRA_ARGS+=("$1"); shift ;;
    esac
done

# Resolve Python binary
if [ -z "$PYTHON_BIN" ]; then
    for cand in \
        "${CONDA_PREFIX:-}/bin/python" \
        "/home/jimartin/.conda/envs/roman-trexs-uv/bin/python" \
        "/Users/jimartin/miniforge3/envs/roman-trexs-uv/bin/python" \
        "$(command -v python 2>/dev/null || true)"; do
        if [ -n "$cand" ] && [ -x "$cand" ]; then
            PYTHON_BIN="$cand"
            break
        fi
    done
fi
PYTHON_BIN="${PYTHON_BIN:-python}"

CMD_ARGS=(
    "$BUILD_SCRIPT"
    "--pid" "$PID"
    "--filter" "$FILTER"
    "--detector" "$DETECTOR"
    "--execution-plan" "$EXECUTION_PLAN"
    "--catalog-format" "mast_l4"
    "--stpsf"
    "--plot"
    "--workers" "$WORKERS"
    "--worker-backend" "$WORKER_BACKEND"
)

if [ "$ENV_MODE" = "smdc" ]; then
    DATA_DIR="${DATA_DIR:-/home/jimartin/romcom}"
    OUTPUT_DATA_DIR="${OUTPUT_DATA_DIR:-/home/jimartin/romcom}"
    ENV_FILE="${ENV_FILE:-/home/jimartin/trexs/env_config/romcom_config.env}"
    CMD_ARGS+=("--smdc" "--mast-l2")
    [ -n "$ENV_FILE" ] && CMD_ARGS+=("--env-file" "$ENV_FILE")
else
    DATA_DIR="${DATA_DIR:-/Users/jimartin/Work/ROMAN/data/romcom}"
    OUTPUT_DATA_DIR="${OUTPUT_DATA_DIR:-$DATA_DIR}"
fi

CMD_ARGS+=("--data-dir" "$DATA_DIR" "--output-data-dir" "$OUTPUT_DATA_DIR")

if [ ${#EXTRA_ARGS[@]} -gt 0 ]; then
    CMD_ARGS+=("${EXTRA_ARGS[@]}")
fi

echo "========================================================================"
echo "Building Roman WFI Global ePSF Library ($ENV_MODE)"
echo "========================================================================"
echo "Program ID     : $PID"
echo "Filter         : $FILTER"
echo "Detectors      : $DETECTOR"
echo "Execution Plan : $EXECUTION_PLAN"
echo "Catalog Format : mast_l4"
echo "STPSF Starter  : enabled (--stpsf)"
echo "Diag Plots     : enabled (--plot, per-CCD + focal-plane mosaic)"
echo "Workers        : $WORKERS ($WORKER_BACKEND)"
echo "Input Data Dir : $DATA_DIR"
echo "Output Dir     : $OUTPUT_DATA_DIR"
echo "Python         : $PYTHON_BIN"
echo "========================================================================"

"$PYTHON_BIN" "${CMD_ARGS[@]}"
