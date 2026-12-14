#!/usr/bin/env bash
# ==============================================================================
# run_batch_local.sh
#
# High-performance batch runner for Roman WFI light curve extraction, supporting
# both local workstations (--env local, default) and SMDC compute nodes
# (--env smdc / --smdc). Uses roman_cuts.com multi-target cutouts (opening each
# ASDF once) and distributes targets across single-threaded CPU workers.
#
# Output destinations:
#   - Light curve FITS : <out-base>/pid<PID:05>/lightcurves/sca<SCA:02>/<batch>/trexs_roman_wfi_pid<pid>_wfi<SCA:02>_<FILTER>_<source_id>_lc.fits
#   - Diagnostic PNGs  : <out-base>/pid<PID:05>/figures/sca<SCA:02>/<batch>/trexs_roman_wfi_pid<pid>_wfi<SCA:02>_<FILTER>_<source_id>_fig.png
#   - Target logs      : <out-base>/pid<PID:05>/logs/sca<SCA:02>/<batch>/trexs_roman_wfi_pid<pid>_wfi<SCA:02>_<FILTER>_<source_id>_log.log
# ==============================================================================

set -eo pipefail

# 1. Enforce strict single-threaded BLAS/OpenMP per worker process
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export VECLIB_MAXIMUM_THREADS=1
export NUMEXPR_NUM_THREADS=1

# Resolve script directory and repository paths
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPOS_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Default configuration values
ENV_MODE="local"
PID="1055"
DETECTOR="2"
FILTER="F146"
EXECUTION_PLAN="1"
DATA_DIR=""
DATA_DIR_SET="0"
OUTPUT_BASE_DIR=""
OUTPUT_BASE_DIR_SET="0"
ENV_FILE=""
ENV_FILE_SET="0"
TARGETS_FILE=""
CATALOG=""
EPSF=""
IMAGE_LIST=""
OUTPUT_DIR=""
LOG_DIR=""
FIGURE_DIR=""
NUM_WORKERS="8"
CUTOUT_WORKERS="8"
MAX_FILES=""
MAX_TARGETS=""
OVERWRITE_FLAG=""
DO_DIA_FLAG=""
USE_DUMO_FLAG=""
MAST_L2_FLAG=""
MAST_L2_SET="0"
PACKAGE_ARCHIVES="0"
PUSH_S3="0"
PUSH_ONLY="0"
DRY_RUN_S3="0"
S3_DEST_DIR=""
S3_DEST_DIR_SET="0"
ARCHIVE_DIR=""
KEEP_ARCHIVES="0"
KEEP_FILES="0"

# Locate python binary (preferring active or installed roman-trexs-uv environment)
PYTHON_BIN=""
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
PYTHON_BIN="${PYTHON_BIN:-python}"

BATCH_EXTRACT_SCRIPT="$REPOS_DIR/roman-lcs/src/roman_lcs/scripts/extract_batch_lightcurves.py"

usage() {
    cat <<EOF
Usage: $(basename "$0") [options]

Options:
  -f, --file FILE              Path to batch target list text file (format: ra dec cutout_size plot_flag target_id).
                               Required.
  --env MODE                   Execution environment: 'local' (default) or 'smdc'.
  --smdc                       Shortcut for --env smdc (uses /home/jimartin/romcom inputs, MAST L2,
                               /home/jimartin/trexs/env_config/romcom_config.env, and /data/jimartin/romcom outputs).
  --local                      Shortcut for --env local.
  -j, --jobs N                 Number of parallel single-CPU workers for LCExtractor. (Default: 8)
  --cutout-workers N           Number of concurrent I/O workers for make_cutout. (Default: 8)
  -p, --pid PID                Program ID. (Default: 1055)
  -d, --detector SCA           Detector / SCA integer (1-18). (Default: 2)
  -b, --filter FILTER          Filter name. (Default: F146)
  --execution-plan N           Execution plan number for L2 query/filtering. (Default: 1)
  --catalog FILE               Path to source catalog file (CSV, XYM, Parquet, or 'mast'). (Auto-detected if omitted)
  --epsf FILE                  Path to photutils ePSF model FITS file. (Auto-detected if omitted)
  --image-list FILE            Path to text file with L2 image paths. (Auto-detected if omitted)
  --mast-l2 / --no-mast-l2     Force querying MAST for L2 exposures (enabled by default in --smdc when no image list).
  --env-file FILE              Env/token file setting MAST_API_TOKEN (SMDC default: /home/jimartin/trexs/env_config/romcom_config.env).
  --data-dir DIR               Input data directory used to locate catalogs, ePSF, and optional local ASDF files.
                               (Default: /Users/jimartin/Work/ROMAN/data/romcom in local, /home/jimartin/romcom in smdc)
  --output-base-dir DIR        Base root directory for pid<PID:05>/{lightcurves,logs,figures} outputs.
                               (Default: <data-dir> in local, /data/jimartin/romcom in smdc)
  -o, --output-dir DIR         Explicit folder where light curve FITS files will be saved.
  --log-dir DIR                Explicit output directory for per-target logs.
  --figure-dir DIR             Explicit output directory for diagnostic plots.
  --max-files N                Limit number of L2 exposures (useful for quick testing).
  --max-targets N              Limit number of targets to extract from the batch file.
  --overwrite                  Overwrite existing FITS files (default is to skip already extracted targets).
  --do-dia                     Enable Difference Image Analysis (DIA) photometry via blotblob.
  --no-do-dia                  Disable Difference Image Analysis (DIA) photometry (default).
  --use-dumo                   Also run data + dumo extraction (saved with dumo_ prefix).
  --no-use-dumo                Disable data + dumo extraction (default).
  --package                    Package lightcurves, figures, and logs into per-type .tar.gz archives
                               and remove verified individual FITS/PNG/log files (unless --keep-files).
  --push-s3                    Create .tar.gz archives, push them to <s3-dest-dir>/pid<PID:05>/sca<SCA:02>/,
                               and clean up verified local .tar.gz and individual files (opt-in).
  --no-push-s3                 Disable S3 packaging and upload (default).
  --push-only                  Skip Python extraction and package/push an existing completed batch.
  --s3-dest-dir DIR            S3 mount base directory (SMDC default: /mnt/smdc-rom-com-ops/rrn-ops/jimartin).
  --archive-dir DIR            Local staging directory for .tar.gz files
                               (Default: <output-base-dir>/pid<PID:05>/archives/sca<SCA:02>).
  --keep-archives              Retain local staging .tar.gz files after pushing to S3.
  --keep-files                 Retain individual FITS, PNG, and log files after tarball verification.
  --dry-run-s3                 Stage archives locally and print S3 push/cleanup actions without copying or deleting.
  -h, --help                   Show this help message.

Examples:
  # Local machine:
  $(basename "$0") -f trexs-pipeline/batches/targets_pid01055_sca02_batch0001.txt -j 8 --do-dia

  # SMDC compute node (extract + package + push tarballs to S3 mount):
  $(basename "$0") --smdc -f /home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_batch0001.txt -j 32 --cutout-workers 16 --do-dia --push-s3
EOF
    exit "${1:-0}"
}

# Parse command line options
while [[ $# -gt 0 ]]; do
    case "$1" in
        -f|--file) TARGETS_FILE="$2"; shift 2 ;;
        --env) ENV_MODE="$(echo "$2" | tr '[:upper:]' '[:lower:]')"; shift 2 ;;
        --smdc) ENV_MODE="smdc"; shift 1 ;;
        --local) ENV_MODE="local"; shift 1 ;;
        -j|--jobs) NUM_WORKERS="$2"; shift 2 ;;
        --cutout-workers) CUTOUT_WORKERS="$2"; shift 2 ;;
        -p|--pid) PID="$2"; shift 2 ;;
        -d|--detector) DETECTOR="$2"; shift 2 ;;
        -b|--filter) FILTER="$2"; shift 2 ;;
        --execution-plan|--exec-plan) EXECUTION_PLAN="$2"; shift 2 ;;
        --catalog) CATALOG="$2"; shift 2 ;;
        --epsf) EPSF="$2"; shift 2 ;;
        --image-list) IMAGE_LIST="$2"; shift 2 ;;
        --mast-l2) MAST_L2_FLAG="--mast-l2"; MAST_L2_SET="1"; shift 1 ;;
        --no-mast-l2) MAST_L2_FLAG="--no-mast-l2"; MAST_L2_SET="1"; shift 1 ;;
        --env-file) ENV_FILE="$2"; ENV_FILE_SET="1"; shift 2 ;;
        --data-dir) DATA_DIR="$2"; DATA_DIR_SET="1"; shift 2 ;;
        --output-base-dir) OUTPUT_BASE_DIR="$2"; OUTPUT_BASE_DIR_SET="1"; shift 2 ;;
        -o|--output-dir) OUTPUT_DIR="$2"; shift 2 ;;
        --log-dir) LOG_DIR="$2"; shift 2 ;;
        --figure-dir) FIGURE_DIR="$2"; shift 2 ;;
        --max-files) MAX_FILES="$2"; shift 2 ;;
        --max-targets) MAX_TARGETS="$2"; shift 2 ;;
        --overwrite) OVERWRITE_FLAG="--overwrite"; shift 1 ;;
        --do-dia) DO_DIA_FLAG="--do-dia"; shift 1 ;;
        --no-do-dia) DO_DIA_FLAG="--no-do-dia"; shift 1 ;;
        --use-dumo) USE_DUMO_FLAG="--use-dumo"; shift 1 ;;
        --no-use-dumo) USE_DUMO_FLAG="--no-use-dumo"; shift 1 ;;
        --package) PACKAGE_ARCHIVES="1"; shift 1 ;;
        --no-package) PACKAGE_ARCHIVES="0"; shift 1 ;;
        --push-s3) PACKAGE_ARCHIVES="1"; PUSH_S3="1"; shift 1 ;;
        --no-push-s3) PUSH_S3="0"; shift 1 ;;
        --push-only) PACKAGE_ARCHIVES="1"; PUSH_S3="1"; PUSH_ONLY="1"; shift 1 ;;
        --s3-dest-dir) S3_DEST_DIR="$2"; S3_DEST_DIR_SET="1"; shift 2 ;;
        --archive-dir) ARCHIVE_DIR="$2"; shift 2 ;;
        --keep-archives) KEEP_ARCHIVES="1"; shift 1 ;;
        --no-keep-archives) KEEP_ARCHIVES="0"; shift 1 ;;
        --keep-files) KEEP_FILES="1"; shift 1 ;;
        --no-keep-files) KEEP_FILES="0"; shift 1 ;;
        --dry-run-s3) PACKAGE_ARCHIVES="1"; PUSH_S3="1"; DRY_RUN_S3="1"; shift 1 ;;
        -h|--help) usage 0 ;;
        *) echo "Unknown option: $1" >&2; usage 1 ;;
    esac
done

if [ "$ENV_MODE" != "local" ] && [ "$ENV_MODE" != "smdc" ]; then
    echo "Error: Invalid --env mode '$ENV_MODE'. Expected 'local' or 'smdc'." >&2
    exit 1
fi

if [ -z "$TARGETS_FILE" ]; then
    echo "Error: Target batch file is required (-f / --file)." >&2
    usage 1
fi

if [ ! -f "$TARGETS_FILE" ]; then
    echo "Error: Target file not found: $TARGETS_FILE" >&2
    exit 1
fi

# Apply environment-specific defaults without overriding explicit flags
if [ "$ENV_MODE" = "smdc" ]; then
    export ROMAN_ENV="smdc"
    [ "$DATA_DIR_SET" = "0" ] && DATA_DIR="/home/jimartin/romcom"
    [ "$OUTPUT_BASE_DIR_SET" = "0" ] && OUTPUT_BASE_DIR="/data/jimartin/romcom"
    if [ "$ENV_FILE_SET" = "0" ] && [ -f "/home/jimartin/trexs/env_config/romcom_config.env" ]; then
        ENV_FILE="/home/jimartin/trexs/env_config/romcom_config.env"
    fi
    if [ "$MAST_L2_SET" = "0" ] && [ -z "$IMAGE_LIST" ]; then
        MAST_L2_FLAG="--mast-l2"
    fi
    [ "$S3_DEST_DIR_SET" = "0" ] && S3_DEST_DIR="/mnt/smdc-rom-com-ops/rrn-ops/jimartin"
else
    [ "$DATA_DIR_SET" = "0" ] && DATA_DIR="/Users/jimartin/Work/ROMAN/data/romcom"
    [ "$OUTPUT_BASE_DIR_SET" = "0" ] && OUTPUT_BASE_DIR="$DATA_DIR"
    [ "$S3_DEST_DIR_SET" = "0" ] && S3_DEST_DIR="/mnt/smdc-rom-com-ops/rrn-ops/jimartin"
fi

# Source env/token file if configured
if [ -n "$ENV_FILE" ]; then
    if [ ! -f "$ENV_FILE" ]; then
        echo "Error: Env/token file not found: $ENV_FILE" >&2
        exit 1
    fi
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a
fi

# Normalize PID and SCA
CLEAN_PID="$(echo "$PID" | sed 's/^0*//')"
[ -z "$CLEAN_PID" ] && CLEAN_PID="$PID"
PID_5="$(printf "%05d" "$CLEAN_PID")"
SCA_2="$(printf "%02d" "$DETECTOR")"
FILTER_LOWER="$(echo "$FILTER" | tr '[:upper:]' '[:lower:]')"

# Default to MATCHUP.MASTER.XYM when --catalog is omitted and the file exists
if [ -z "$CATALOG" ] && [ -f "${DATA_DIR}/pid${PID_5}/catalogs/MATCHUP.MASTER.XYM" ]; then
    CATALOG="${DATA_DIR}/pid${PID_5}/catalogs/MATCHUP.MASTER.XYM"
fi

# Resolve output PID root (accepts either <base> or <base>/pid<PID>)
OUT_BASE_CLEAN="${OUTPUT_BASE_DIR%/}"
OUT_BASE_LEAF="$(basename "$OUT_BASE_CLEAN")"
if [ "$OUT_BASE_LEAF" = "pid${PID_5}" ] || [ "$OUT_BASE_LEAF" = "pid${CLEAN_PID}" ]; then
    OUTPUT_PID_DIR="$OUT_BASE_CLEAN"
else
    OUTPUT_PID_DIR="${OUT_BASE_CLEAN}/pid${PID_5}"
fi

# Derive default batch subfolder from TARGETS_FILE (4-digit batch number)
TARGETS_BASENAME=$(basename "$TARGETS_FILE" .txt)
if [[ "$TARGETS_BASENAME" =~ ((near_border_)?batch)([0-9]+) ]]; then
    PREFIX="${BASH_REMATCH[1]}"
    BNUM="${BASH_REMATCH[3]}"
    BATCH_TAG="${PREFIX}$(printf "%04d" "$((10#$BNUM))")"
else
    BATCH_TAG="$TARGETS_BASENAME"
fi

if [ -z "$OUTPUT_DIR" ]; then
    OUTPUT_DIR="${OUTPUT_PID_DIR}/lightcurves/sca${SCA_2}/${BATCH_TAG}"
elif [ "$(basename "$OUTPUT_DIR")" == "lightcurves" ]; then
    OUTPUT_DIR="${OUTPUT_DIR}/sca${SCA_2}/${BATCH_TAG}"
elif [ "$(basename "$OUTPUT_DIR")" == "sca${SCA_2}" ]; then
    OUTPUT_DIR="${OUTPUT_DIR}/${BATCH_TAG}"
fi

if [ -z "$LOG_DIR" ]; then
    LOG_DIR="${OUTPUT_PID_DIR}/logs/sca${SCA_2}/${BATCH_TAG}"
fi

if [ -z "$FIGURE_DIR" ]; then
    FIGURE_DIR="${OUTPUT_PID_DIR}/figures/sca${SCA_2}/${BATCH_TAG}"
fi

if [ -z "$ARCHIVE_DIR" ]; then
    ARCHIVE_DIR="${OUTPUT_PID_DIR}/archives/sca${SCA_2}"
fi

# Resolve S3 target folder: <s3-dest-dir>/pid<PID:05>/sca<SCA:02>
S3_BASE_CLEAN="${S3_DEST_DIR%/}"
S3_BASE_LEAF="$(basename "$S3_BASE_CLEAN")"
if [ "$S3_BASE_LEAF" = "sca${SCA_2}" ]; then
    S3_TARGET_DIR="$S3_BASE_CLEAN"
elif [ "$S3_BASE_LEAF" = "pid${PID_5}" ] || [ "$S3_BASE_LEAF" = "pid${CLEAN_PID}" ]; then
    S3_TARGET_DIR="${S3_BASE_CLEAN}/sca${SCA_2}"
else
    S3_TARGET_DIR="${S3_BASE_CLEAN}/pid${PID_5}/sca${SCA_2}"
fi

echo "========================================================================"
echo "Starting Roman WFI Batch Light Curve Extraction ($ENV_MODE)"
echo "========================================================================"
echo "Execution Mode    : $ENV_MODE (ROMAN_ENV=${ROMAN_ENV:-auto})"
echo "Target Batch File : $TARGETS_FILE"
echo "Program ID (PID)  : $PID"
echo "Detector (SCA)    : $DETECTOR"
echo "Filter            : $FILTER"
echo "Execution Plan    : $EXECUTION_PLAN"
echo "Input Data Dir    : $DATA_DIR"
echo "Output Base Dir   : $OUTPUT_PID_DIR"
echo "Output Directory  : $OUTPUT_DIR"
echo "Log Directory     : $LOG_DIR"
echo "Figure Directory  : $FIGURE_DIR"
[ -n "$ENV_FILE" ] && echo "Env/Token File    : $ENV_FILE"
echo "L2 Source         : $([ "$MAST_L2_FLAG" = "--mast-l2" ] && echo "MAST Query" || echo "Local/Image List (MAST fallback)")"
echo "LCExtractor CPUs  : $NUM_WORKERS (single-threaded BLAS/OpenMP per worker)"
echo "Cutout I/O Threads: $CUTOUT_WORKERS"
echo "DIA Photometry    : $([ "$DO_DIA_FLAG" = "--do-dia" ] && echo enabled || echo disabled)"
echo "Package Archives  : $([ "$PACKAGE_ARCHIVES" = "1" ] && echo "enabled ($ARCHIVE_DIR)" || echo disabled)"
echo "Push to S3 Mount  : $([ "$PUSH_S3" = "1" ] && echo "enabled ($S3_TARGET_DIR)$( [ "$DRY_RUN_S3" = "1" ] && echo ' [DRY-RUN]' )" || echo disabled)"
echo "Python Executable : $PYTHON_BIN"
echo "========================================================================"

if [ "$PUSH_ONLY" != "1" ]; then
    # Assemble command arguments
    CMD_ARGS=(
        "$BATCH_EXTRACT_SCRIPT"
        "-f" "$TARGETS_FILE"
        "--pid" "$PID"
        "--detector" "$DETECTOR"
        "--filter" "$FILTER"
        "--execution-plan" "$EXECUTION_PLAN"
        "-j" "$NUM_WORKERS"
        "--n-cutout-workers" "$CUTOUT_WORKERS"
        "--data-dir" "$DATA_DIR"
        "--output-data-dir" "$OUTPUT_PID_DIR"
    )

    if [ -n "$CATALOG" ]; then
        CMD_ARGS+=("--catalog" "$CATALOG")
    fi

    if [ -n "$EPSF" ]; then
        CMD_ARGS+=("--epsf" "$EPSF")
    fi

    if [ -n "$IMAGE_LIST" ]; then
        CMD_ARGS+=("--image-list" "$IMAGE_LIST")
    fi

    if [ -n "$OUTPUT_DIR" ]; then
        CMD_ARGS+=("-o" "$OUTPUT_DIR")
    fi

    if [ -n "$LOG_DIR" ]; then
        CMD_ARGS+=("--log-dir" "$LOG_DIR")
    fi

    if [ -n "$FIGURE_DIR" ]; then
        CMD_ARGS+=("--figure-dir" "$FIGURE_DIR")
    fi

    if [ -n "$ENV_FILE" ]; then
        CMD_ARGS+=("--env-file" "$ENV_FILE")
    fi

    if [ -n "$MAST_L2_FLAG" ]; then
        CMD_ARGS+=("$MAST_L2_FLAG")
    fi

    if [ -n "$USE_DUMO_FLAG" ]; then
        CMD_ARGS+=("$USE_DUMO_FLAG")
    fi

    if [ -n "$MAX_FILES" ]; then
        CMD_ARGS+=("--max-files" "$MAX_FILES")
    fi

    if [ -n "$MAX_TARGETS" ]; then
        CMD_ARGS+=("--max-targets" "$MAX_TARGETS")
    fi

    if [ -n "$OVERWRITE_FLAG" ]; then
        CMD_ARGS+=("$OVERWRITE_FLAG")
    fi

    if [ -n "$DO_DIA_FLAG" ]; then
        CMD_ARGS+=("$DO_DIA_FLAG")
    fi

    # Execute python batch extractor
    PYTHONPATH="$REPOS_DIR/roman-lcs/src:$REPOS_DIR/roman-cuts/src:$REPOS_DIR/roman-epsf/src:$REPOS_DIR/blot-blob/src:${PYTHONPATH:-}" \
        "$PYTHON_BIN" "${CMD_ARGS[@]}"
else
    echo "[Push-Only] Skipping extraction; packaging existing outputs for $BATCH_TAG."
fi

# ==============================================================================
# POST-EXTRACTION ARCHIVING & S3 BUCKET PUSH (OPT-IN)
# ==============================================================================

verify_s3_mount() {
    local target_dir="$1"
    if [[ "$target_dir" == /mnt/* ]]; then
        local mount_top
        local sub_mount
        mount_top="/mnt/$(echo "$target_dir" | cut -d'/' -f3)"
        sub_mount="/mnt/$(echo "$target_dir" | cut -d'/' -f3-4)"
        if [ ! -d "$mount_top" ]; then
            echo "Error: S3 mount root directory does not exist: $mount_top" >&2
            return 1
        fi
        # Ensure we are not writing to an unmounted local /mnt stub
        if [ ! -d "$S3_BASE_CLEAN" ]; then
            if command -v mountpoint >/dev/null 2>&1; then
                if ! mountpoint -q "$mount_top" && ! mountpoint -q "$sub_mount"; then
                    echo "Error: S3 path appears unmounted ($mount_top / $sub_mount) and $S3_BASE_CLEAN does not exist." >&2
                    return 1
                fi
            elif [ -z "$(ls -A "$mount_top" 2>/dev/null)" ]; then
                echo "Error: S3 mount root $mount_top is empty and $S3_BASE_CLEAN does not exist." >&2
                return 1
            fi
        fi
    fi
    return 0
}

find_matching_files() {
    local src_dir="$1"
    local label="$2"
    if [ "$label" = "lightcurves" ]; then
        find "$src_dir" -maxdepth 1 -type f -name "*.fits"
    elif [ "$label" = "figures" ]; then
        find "$src_dir" -maxdepth 1 -type f -name "*.png"
    else
        find "$src_dir" -maxdepth 1 -type f \( -name "*.log" -o -name "*.txt" \)
    fi
}

package_output_dir() {
    local label="$1"
    local src_dir="$2"
    local tar_path="$3"

    if [ ! -d "$src_dir" ]; then
        echo "[Archive][$label] Skipping: directory does not exist ($src_dir)"
        return 1
    fi

    local n_files
    n_files=$(find_matching_files "$src_dir" "$label" | wc -l | tr -d ' ')
    if [ "$n_files" -eq 0 ]; then
        echo "[Archive][$label] Skipping: no matching files found in $src_dir"
        return 1
    fi

    local tmp_tar="${tar_path}.tmp.$$"
    rm -f "$tmp_tar"
    # Option A layout: archive contains <batch_tag>/<files> (exclude active Slurm stdout/err files)
    tar --exclude='slurm-*.out' --exclude='slurm-*.err' -C "$(dirname "$src_dir")" -czf "$tmp_tar" "$(basename "$src_dir")"
    if ! tar -tzf "$tmp_tar" >/dev/null 2>&1; then
        rm -f "$tmp_tar"
        echo "Error: Tarball integrity verification failed for $label ($tmp_tar)" >&2
        return 2
    fi
    mv -f "$tmp_tar" "$tar_path"
    echo "[Archive][$label] Created and verified $tar_path ($n_files files)"
    return 0
}

remove_source_files() {
    local label="$1"
    local src_dir="$2"
    local n_removed
    n_removed=$(find_matching_files "$src_dir" "$label" | wc -l | tr -d ' ')
    if [ "$n_removed" -gt 0 ]; then
        if [ "$label" = "lightcurves" ]; then
            find "$src_dir" -maxdepth 1 -type f -name "*.fits" -delete
        elif [ "$label" = "figures" ]; then
            find "$src_dir" -maxdepth 1 -type f -name "*.png" -delete
        else
            find "$src_dir" -maxdepth 1 -type f \( -name "*.log" -o -name "*.txt" \) -delete
        fi
        echo "[Cleanup][$label] Removed $n_removed individual file(s) from $src_dir"
    fi
}

if [ "$PACKAGE_ARCHIVES" = "1" ]; then
    echo "========================================================================"
    echo "Packaging Batch Outputs into .tar.gz Archives"
    echo "========================================================================"
    mkdir -p "$ARCHIVE_DIR"

    ARCHIVE_PREFIX="pid${PID_5}_sca${SCA_2}_${FILTER_LOWER}_${BATCH_TAG}"
    LABELS=("lightcurves" "figures" "logs")
    SRC_DIRS=("$OUTPUT_DIR" "$FIGURE_DIR" "$LOG_DIR")
    CREATED_TARS=()
    CREATED_LABELS=()
    CREATED_DIRS=()

    for i in "${!LABELS[@]}"; do
        lbl="${LABELS[$i]}"
        sdir="${SRC_DIRS[$i]}"
        tpath="${ARCHIVE_DIR}/${ARCHIVE_PREFIX}_${lbl}.tar.gz"
        set +e
        package_output_dir "$lbl" "$sdir" "$tpath"
        pkg_rc=$?
        set -e
        if [ "$pkg_rc" -eq 0 ]; then
            CREATED_TARS+=("$tpath")
            CREATED_LABELS+=("$lbl")
            CREATED_DIRS+=("$sdir")
        elif [ "$pkg_rc" -eq 2 ]; then
            exit 1
        fi
    done

    if [ "${#CREATED_TARS[@]}" -eq 0 ]; then
        echo "[Archive] No non-empty output directories found to package."
        exit 0
    fi

    if [ "$PUSH_S3" = "1" ]; then
        if [ "$DRY_RUN_S3" = "1" ]; then
            echo "[Dry-Run] Would verify S3 mount and copy archives to: $S3_TARGET_DIR"
            for i in "${!CREATED_TARS[@]}"; do
                echo "[Dry-Run]   ${CREATED_TARS[$i]} -> ${S3_TARGET_DIR}/$(basename "${CREATED_TARS[$i]}")"
            done
            [ "$KEEP_FILES" != "1" ] && echo "[Dry-Run] Would remove individual FITS/PNG/log files after verification."
            [ "$KEEP_ARCHIVES" != "1" ] && echo "[Dry-Run] Would remove local staging tarballs after S3 verification."
        else
            verify_s3_mount "$S3_TARGET_DIR"
            mkdir -p "$S3_TARGET_DIR"
            echo "Pushing ${#CREATED_TARS[@]} archive(s) to S3 mount: $S3_TARGET_DIR"
            for i in "${!CREATED_TARS[@]}"; do
                src_tar="${CREATED_TARS[$i]}"
                lbl="${CREATED_LABELS[$i]}"
                sdir="${CREATED_DIRS[$i]}"
                dst_tar="${S3_TARGET_DIR}/$(basename "$src_tar")"

                # Remove pre-existing remote file first for S3 FUSE mounts (e.g. mountpoint-s3)
                [ -e "$dst_tar" ] && rm -f "$dst_tar"
                cp "$src_tar" "$dst_tar"

                src_bytes="$(wc -c < "$src_tar" | tr -d ' ')"
                dst_bytes="$(wc -c < "$dst_tar" | tr -d ' ')"
                if [ ! -f "$dst_tar" ] || [ "$src_bytes" != "$dst_bytes" ]; then
                    echo "Error: S3 upload size verification failed for $dst_tar ($dst_bytes vs $src_bytes bytes)" >&2
                    exit 1
                fi
                echo "[S3][$lbl] Pushed and verified $dst_tar ($dst_bytes bytes)"

                if [ "$KEEP_FILES" != "1" ]; then
                    remove_source_files "$lbl" "$sdir"
                fi
                if [ "$KEEP_ARCHIVES" != "1" ]; then
                    rm -f "$src_tar"
                    echo "[Cleanup][$lbl] Removed local staging archive $src_tar"
                fi
            done
        fi
    else
        # --package without --push-s3: keep .tar.gz archives, clean up single files unless --keep-files
        if [ "$DRY_RUN_S3" != "1" ] && [ "$KEEP_FILES" != "1" ]; then
            for i in "${!CREATED_LABELS[@]}"; do
                remove_source_files "${CREATED_LABELS[$i]}" "${CREATED_DIRS[$i]}"
            done
        fi
    fi
fi
