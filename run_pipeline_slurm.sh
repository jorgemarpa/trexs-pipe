#!/usr/bin/env bash
# ==============================================================================
# run_pipeline_slurm.sh
#
# Slurm job wrapper for Roman WFI batch light curve extraction in SMDC.
# Delegates extraction, tarball packaging (--package), and verified cleanup of
# individual FITS/PNG/log files to run_batch_local.sh without pushing to S3.
#
# Usage:
#   sbatch trexs-pipeline/run_pipeline_slurm.sh [--execution-plan N] <batch_file_path> [extra run_batch_local.sh options]
# ==============================================================================

#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem=96GB
#SBATCH --time=03:00:00
#SBATCH --partition=mem-lg
#SBATCH --job-name=trexes-lc-extraction-batchNNNN
#SBATCH --output=/data/jimartin/romcom/pid01055/logs/sca02/slurm-%x-%j.out
#SBATCH --error=/data/jimartin/romcom/pid01055/logs/sca02/slurm-%x-%j.err

set -eo pipefail

TARGETS_FILE=""
EXECUTION_PLAN="${EXECUTION_PLAN:-1}"
IS_HELP="0"
EXTRA_ARGS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        -f|--file) TARGETS_FILE="$2"; shift 2 ;;
        --execution-plan|--exec-plan) EXECUTION_PLAN="$2"; shift 2 ;;
        --execution-plan=*|--exec-plan=*) EXECUTION_PLAN="${1#*=}"; shift 1 ;;
        -h|--help) IS_HELP="1"; EXTRA_ARGS+=("$1"); shift 1 ;;
        *)
            if [ -z "$TARGETS_FILE" ] && [[ "$1" != -* ]]; then
                TARGETS_FILE="$1"; shift 1
            else
                EXTRA_ARGS+=("$1"); shift 1
            fi ;;
    esac
done

if [ "$IS_HELP" != "1" ]; then
    : "${TARGETS_FILE:?Usage: sbatch trexs-pipeline/run_pipeline_slurm.sh [--execution-plan N] <batch_file_path> [extra options]}"
fi

# Default SMDC configuration (overridable via environment or extra CLI flags)
PID="${PID:-1055}"
DETECTOR="${DETECTOR:-2}"
FILTER="${FILTER:-F146}"
CATALOG_FILE="${CATALOG_FILE:-/home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM}"
CONDA_PACK_TAR="${CONDA_PACK_TAR:-/home/jimartin/trexs/env_config/conda_env_roman-trexs-uv.tar.gz}"
NUM_WORKERS="${SLURM_CPUS_PER_TASK:-8}"
CUTOUT_WORKERS="${CUTOUT_WORKERS:-32}"
DO_DIA="${DO_DIA:-1}"
USE_DUMO="${USE_DUMO:-1}"

DIA_FLAG="--no-do-dia"
if [ "$DO_DIA" = "1" ] || [ "$DO_DIA" = "true" ]; then
    DIA_FLAG="--do-dia"
fi

DUMO_FLAG="--no-use-dumo"
if [ "$USE_DUMO" = "1" ] || [ "$USE_DUMO" = "true" ]; then
    DUMO_FLAG="--use-dumo"
fi

# Resolve run_batch_local.sh even when Slurm executes a spooled copy of this script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_BATCH_SCRIPT="${SCRIPT_DIR}/run_batch_local.sh"
if [ -n "${SLURM_SUBMIT_DIR:-}" ]; then
    if [ -f "${SLURM_SUBMIT_DIR}/trexs-pipeline/run_batch_local.sh" ]; then
        RUN_BATCH_SCRIPT="${SLURM_SUBMIT_DIR}/trexs-pipeline/run_batch_local.sh"
    elif [ -f "${SLURM_SUBMIT_DIR}/run_batch_local.sh" ]; then
        RUN_BATCH_SCRIPT="${SLURM_SUBMIT_DIR}/run_batch_local.sh"
    fi
fi

if [ ! -f "$RUN_BATCH_SCRIPT" ]; then
    echo "Error: Could not locate run_batch_local.sh ($RUN_BATCH_SCRIPT)" >&2
    exit 1
fi

NODE_ENV_DIR=""
cleanup_node_env() {
    if [ -n "$NODE_ENV_DIR" ] && [ -d "$NODE_ENV_DIR" ]; then
        rm -rf "$NODE_ENV_DIR"
        echo "Cleaned up node-local conda environment: $NODE_ENV_DIR"
    fi
}
trap cleanup_node_env EXIT INT TERM

if [ "$IS_HELP" != "1" ]; then
    if [ ! -f "$CONDA_PACK_TAR" ]; then
        echo "Error: Packaged conda environment archive not found: $CONDA_PACK_TAR" >&2
        exit 1
    fi

    # Verify $TMPDIR on the compute node; fall back to /tmp if unavailable
    if [ -n "${TMPDIR:-}" ] && [ -d "$TMPDIR" ] && [ -w "$TMPDIR" ]; then
        NODE_SCRATCH_BASE="${TMPDIR%/}"
    else
        NODE_SCRATCH_BASE="/tmp"
    fi
    NODE_ENV_DIR="${NODE_SCRATCH_BASE}/${USER:-$(id -un)}/roman-trexs-uv_${SLURM_JOB_ID:-$$}"
    mkdir -p "$NODE_ENV_DIR"

    echo "Staging conda-pack archive $CONDA_PACK_TAR -> $NODE_ENV_DIR"
    tar -xzf "$CONDA_PACK_TAR" -C "$NODE_ENV_DIR"

    # Activate staged environment and fix prefixes with conda-unpack
    # shellcheck disable=SC1091
    set +e
    source "${NODE_ENV_DIR}/bin/activate"
    if command -v conda-unpack >/dev/null 2>&1; then
        conda-unpack
    elif [ -x "${NODE_ENV_DIR}/bin/conda-unpack" ]; then
        "${NODE_ENV_DIR}/bin/conda-unpack"
    fi
    set -e
fi

echo "Slurm Job ${SLURM_JOB_ID:-local} (${SLURM_JOB_NAME:-manual}) on $(hostname): $TARGETS_FILE (plan=$EXECUTION_PLAN)"

bash "$RUN_BATCH_SCRIPT" --smdc \
    ${TARGETS_FILE:+-f "$TARGETS_FILE"} \
    --catalog "$CATALOG_FILE" \
    -p "$PID" \
    -d "$DETECTOR" \
    -b "$FILTER" \
    --execution-plan "$EXECUTION_PLAN" \
    -j "$NUM_WORKERS" \
    --cutout-workers "$CUTOUT_WORKERS" \
    "$DIA_FLAG" \
    "$DUMO_FLAG" \
    --package \
    "${EXTRA_ARGS[@]}"
