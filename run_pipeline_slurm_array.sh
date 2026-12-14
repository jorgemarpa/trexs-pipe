#!/usr/bin/env bash
# ==============================================================================
# run_pipeline_slurm_array.sh
#
# Slurm job array wrapper for Roman WFI batch light curve extraction in SMDC.
# Runs all 253 batches (batch0001..batch0253) with at most 30 concurrent jobs
# on the mem-lg partition, delegating each task to run_pipeline_slurm.sh.
#
# Usage:
#   sbatch trexs-pipeline/run_pipeline_slurm_array.sh [extra run_batch_local.sh options]
#   BATCH_DIR=/path/to/batches sbatch --array=1-253%30 trexs-pipeline/run_pipeline_slurm_array.sh
# ==============================================================================

#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem=96GB
#SBATCH --time=03:00:00
#SBATCH --partition=mem-lg
#SBATCH --array=1-253%5
#SBATCH --job-name=trexes-lc-array
#SBATCH --output=/data/jimartin/romcom/pid01055/logs/sca02/slurm-%x-%A_%a.out
#SBATCH --error=/data/jimartin/romcom/pid01055/logs/sca02/slurm-%x-%A_%a.err

set -eo pipefail

PID="${PID:-1055}"
DETECTOR="${DETECTOR:-2}"
CLEAN_PID="$(echo "$PID" | sed 's/^0*//')"
[ -z "$CLEAN_PID" ] && CLEAN_PID="$PID"
PID_5="$(printf "%05d" "$CLEAN_PID")"
SCA_2="$(printf "%02d" "$DETECTOR")"

BATCH_DIR="${BATCH_DIR:-/home/jimartin/trexs/trexs-pipeline/pid${PID_5}-1}"
TASK_ID="${SLURM_ARRAY_TASK_ID:?SLURM_ARRAY_TASK_ID is not set (submit via sbatch)}"
BATCH_NUM="$(printf "%04d" "$((10#$TASK_ID))")"
TARGETS_FILE="${BATCH_DIR}/targets_pid${PID_5}_sca${SCA_2}_batch${BATCH_NUM}.txt"

if [ ! -f "$TARGETS_FILE" ]; then
    echo "Error: Target batch file not found: $TARGETS_FILE" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_SLURM_SCRIPT="${SCRIPT_DIR}/run_pipeline_slurm.sh"
if [ -n "${SLURM_SUBMIT_DIR:-}" ]; then
    if [ -f "${SLURM_SUBMIT_DIR}/trexs-pipeline/run_pipeline_slurm.sh" ]; then
        RUN_SLURM_SCRIPT="${SLURM_SUBMIT_DIR}/trexs-pipeline/run_pipeline_slurm.sh"
    elif [ -f "${SLURM_SUBMIT_DIR}/run_pipeline_slurm.sh" ]; then
        RUN_SLURM_SCRIPT="${SLURM_SUBMIT_DIR}/run_pipeline_slurm.sh"
    fi
fi

if [ ! -f "$RUN_SLURM_SCRIPT" ]; then
    echo "Error: Could not locate run_pipeline_slurm.sh ($RUN_SLURM_SCRIPT)" >&2
    exit 1
fi

exec bash "$RUN_SLURM_SCRIPT" "$TARGETS_FILE" "$@"
