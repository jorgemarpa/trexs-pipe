# How to Run the Roman WFI Light Curve Pipeline on SMDC

User-independent, step-by-step guide to running the full TRExS Roman WFI light curve extraction pipeline for any Program ID (`PID`) on the NASA SMDC AWS cluster (`smdc-roman-east1`).

All catalogs, `l2_prodlists`, target batches, ePSF models, light curve archives, and Slurm logs live under:
```text
/data/<user_name>/romcom/pid<pid_5>/
├── catalogs/        # Input source catalogs (.csv, .parquet, or .xym)
├── l2_prodlists/    # Precomputed MAST L2 product lists (with s3_uri)
├── batches/         # Chunked target batch files (500 targets/batch)
├── epsf/            # Global ePSF FITS models per detector
├── figures/epsf/    # Per-CCD diagnostics & 18-detector focal-plane mosaic
├── archives/sca<DD>/# Packaged .tar.gz archives (lightcurves, figures, logs)
└── logs/sca<DD>/    # Slurm .out / .err logs
```

---

## Step 0: Connect to SMDC & Define Dataset Variables

Log in to SMDC and customize the observation/dataset variables (`PID`, `SCA`, `FILTER`, `EXEC_PLAN`, `DATA_DIR`, etc.) for your target dataset—or skip exporting them and pass the corresponding `--pid`, `--sca`, `--filter`, `--execution-plan`, and `--data-dir` flags explicitly on each script's CLI:

```bash
ssh smdc-roman-east1

export USER_NAME="${USER}"
export PID="1055"
export PID_5="$(printf '%05d' "${PID}")"
export SCA="2"
export SCA_2="$(printf '%02d' "${SCA}")"
export FILTER="F146"
export EXEC_PLAN="1"

export DATA_DIR="/data/${USER_NAME}/romcom"
export PID_DIR="${DATA_DIR}/pid${PID_5}"
export REPOS_DIR="${HOME}/trexs"   # Folder containing roman-cuts, roman-epsf, blot-blob, roman-lcs, pipeline

mkdir -p "${PID_DIR}"/{catalogs,l2_prodlists,batches,epsf,figures/epsf,archives/sca${SCA_2},logs/sca${SCA_2}}
```

If you have a MAST API token (optional for public datasets, required for proprietary programs), CRDS and STPSF configuration files, export the environment paths from a file (e.g. `${HOME}trexs-pipe/.env_config` with `MAST_API_TOKEN=...`) and source it:
```bash
set -a && source "${HOME}trexs-pipe/.env_config" && set +a
```

---

## Step 1: Install the Conda Environment (All 4 Packages) & `conda-pack`

Create a Python 3.12 conda environment and install the 4 pipeline packages (`roman-cuts`, `roman-epsf`, `blot-blob`, `roman-lcs`) in editable or standard mode, then pack it for fast Slurm compute-node staging:

```bash
conda create -n roman-trexs-uv python=3.12 -y
conda activate roman-trexs-uv
pip install uv conda-pack

# Clone repositories if not already present under $REPOS_DIR
mkdir -p "${REPOS_DIR}" && cd "${REPOS_DIR}"
# git clone https://github.com/jorgemarpa/roman-cuts.git
# git clone https://github.com/jorgemarpa/roman-epsf.git
# git clone https://github.com/jorgemarpa/blot-blob.git | currently private
# git clone https://github.com/jorgemarpa/roman-lcs.git

# Install all 4 packages with required extras
uv pip install -e "${REPOS_DIR}/roman-cuts[com]"
uv pip install -e "${REPOS_DIR}/roman-epsf[cli,crds,dq]"
uv pip install -e "${REPOS_DIR}/blot-blob"
uv pip install -e "${REPOS_DIR}/roman-lcs[dia,crds]"

# Pack the environment for Slurm nodes (staged into node-local $TMPDIR / /tmp)
mkdir -p "${REPOS_DIR}/env_config"
conda pack -n roman-trexs-uv -o "${REPOS_DIR}/env_config/conda_env_roman-trexs-uv.tar.gz" --ignore-editable-packages
```

*(Note: verify `CRDS` settings if using CRDS reference files: `export CRDS_SERVER_URL="https://roman-crds.stsci.edu"`, `export CRDS_OBSERVATORY="roman"`, `export CRDS_PATH="${HOME}/crds_cache"` or use the shared files n the S3 bucket `/mnt/roman-science/crds`)*

---

## Step 2: Start an Interactive Compute Node (Recommended for Prep Tasks)

Avoid running Python tasks (`precompute_products_l2.py`, catalog conversion, `generate_target_list.py`, `build_program_epsf.py`) directly on the login node. Allocate an interactive compute node instead, check the assigned hostname, and SSH into it:

```bash
# On the SMDC login node:
salloc --nodes=1 --ntasks=1 --cpus-per-task=8 --time=2:00:00 --partition=cpu-lg --mem=16GB --job-name=batch-lc-run --no-shell

# Find the assigned compute node (e.g., cpu-lg-dy-c7i-8xlarge-1)
squeue -u "${USER}"

# SSH into the compute node, re-export Step 0 variables (or source your env), and activate conda
ssh <compute_node_hostname>
conda activate roman-trexs-uv
```

---

## Step 3: Precompute `l2_prodlists` Files

From your interactive compute node, query MAST once across all 18 detectors (`1-18`) to cache L2 exposure tables (including `execution_plan` and `s3_uri` for direct AWS `s3://stpubdata/...` streaming):

```bash
cd "${REPOS_DIR}"
python trexs-pipe/precompute_products_l2.py \
    --pid "${PID}" \
    --filter "${FILTER}" \
    --detector all \
    --output-dir "${PID_DIR}/l2_prodlists" \
    --workers 2
```

This writes `${PID_DIR}/l2_prodlists/products_l2_pid${PID_5}_wfi<DD>_f146.csv` for each detector.

---

## Step 4: Prepare & Save the Input Catalog

`roman_lcs.catalog.load_catalog` accepts `.csv`, `.parquet`, or `.xym` (`MATCHUP.MASTER.XYM`) catalogs under `${PID_DIR}/catalogs/`.

### Minimum Required Columns
| Column | Description | Notes |
| :--- | :--- | :--- |
| `source_id` (or `target_id`) | Unique source identifier | String ID; if omitted, IAU `J...` IDs are generated from `(ra, dec)` |
| `ra` | Right Ascension (deg, ICRS) | Float |
| `dec` | Declination (deg, ICRS) | Float |
| `f146_ab_mag` **or** `f146_inst_mag` **or** `f146_flux` | Brightness in target filter (`F146`) | AB mag, instrumental mag, or DN/s flux (at least one required) |

### Example: Convert a Custom Input Table to CSV / Parquet
```python
import pandas as pd

# Replace with your raw table load (e.g., ASCII, FITS, ECSV, etc.)
raw = pd.read_csv("my_raw_catalog.txt", delim_whitespace=True)

# Standardize to minimum accepted columns
cat = pd.DataFrame({
    "source_id": raw["id"].astype(str),
    "ra": raw["ra"].astype(float),
    "dec": raw["dec"].astype(float),
    # Provide at least one of: f146_ab_mag, f146_inst_mag, or f146_flux
    "f146_ab_mag": raw["mag_f146"].astype(float),
})

out_csv = f"/data/{USER_NAME}/romcom/pid{PID_5}/catalogs/pid{PID_5}_input_catalog.csv"
out_pq = f"/data/{USER_NAME}/romcom/pid{PID_5}/catalogs/pid{PID_5}_input_catalog.parquet"
cat.to_csv(out_csv, index=False)
cat.to_parquet(out_pq, index=False)
```

Set your catalog path for the remaining steps:
```bash
export CATALOG_FILE="${PID_DIR}/catalogs/pid${PID_5}_input_catalog.parquet"
```

---

## Step 5: Create Target Batch Files

Generate chunked target batch files (`500` targets per batch by default, or override with `--batch-size`) in `${PID_DIR}/batches/`:

```bash
export BATCH_SIZE="500"

cd "${REPOS_DIR}"
python trexs-pipe/generate_target_list.py \
    --pid "${PID}" \
    --sca "${SCA}" \
    --filter "${FILTER}" \
    --execution-plan "${EXEC_PLAN}" \
    --data-dir "${DATA_DIR}" \
    --catalog "${CATALOG_FILE}" \
    --batch \
    --batch-size "${BATCH_SIZE}" \
    --output-dir "${PID_DIR}/batches" \
    --cutout-size flexible \
    --safe-margin 25 \
    --plot-prob 0.002
```

*(Optional: `--cutout-size flexible` is the default — assigning `45` px for `<18.5` mag, `35` px for `18.5–20.5` mag, and `25` px for `>=20.5` mag — or pass an integer such as `--cutout-size 35` for a fixed size across all targets. Add `--mag-min 18 --mag-max 21 --random-sample` to sample a specific AB magnitude range.)*

Count the generated batches:
```bash
export N_BATCHES="$(ls -1 "${PID_DIR}/batches/targets_pid${PID_5}_sca${SCA_2}_batch"*.txt | wc -l | tr -d ' ')"
echo "Generated ${N_BATCHES} batch files in ${PID_DIR}/batches"
```

---

## Step 6: Build Global ePSF Library (`photutils` + `stpsf`)

Build the global `photutils` ePSF model for all 18 WFI detectors (`F146`), warm-started with `stpsf`, using your input catalog and generating per-CCD diagnostic plots + the 18-detector focal-plane mosaic:

```bash
cd "${REPOS_DIR}"
python roman-epsf/src/roman_epsf/scripts/build_program_epsf.py \
    --pid "${PID}" \
    --filter "${FILTER}" \
    --detector all \
    --execution-plan "${EXEC_PLAN}" \
    --catalog "${CATALOG_FILE}" \
    --data-dir "${DATA_DIR}" \
    --output-data-dir "${DATA_DIR}" \
    --smdc \
    --mast-l2 \
    --stpsf \
    --plot \
    --workers 6 \
    --worker-backend process
```

Outputs:
- ePSF FITS: `${PID_DIR}/epsf/roman_epsf_pid${PID}_wfi<DD>_f146_global.fits`
- Per-CCD diagnostics: `${PID_DIR}/figures/epsf/roman_epsf_pid${PID}_wfi<DD>_f146_global_diag.png`
- Full focal-plane mosaic: `${PID_DIR}/figures/epsf/roman_epsf_pid${PID}_wfi_focal_plane_f146_global.png`

---

## Step 7: Extract Light Curves via Slurm Job Array

Submit the Slurm job array across all `${N_BATCHES}` batch files (`mem-lg`: `8` CPUs, `96GB` RAM, `32` cutout I/O threads, direct AWS S3 L2 streaming, `--do-dia`, `--use-dumo`, and `--package` to archive `.tar.gz` and remove individual FITS/PNG/log files):

```bash
cd "${REPOS_DIR}"
sbatch \
    --array="1-${N_BATCHES}%15" \
    --output="${PID_DIR}/logs/sca${SCA_2}/slurm-%x-%A_%a.out" \
    --error="${PID_DIR}/logs/sca${SCA_2}/slurm-%x-%A_%a.err" \
    --export="ALL,PID=${PID},DETECTOR=${SCA},FILTER=${FILTER},EXECUTION_PLAN=${EXEC_PLAN},BATCH_DIR=${PID_DIR}/batches,CATALOG_FILE=${CATALOG_FILE},CONDA_PACK_TAR=${REPOS_DIR}/env_config/conda_env_roman-trexs-uv.tar.gz" \
    trexs-pipe/run_pipeline_slurm_array.sh \
    --data-dir "${DATA_DIR}" \
    --output-base-dir "${DATA_DIR}"
```
This will run 15 concurrent nodes. If more are available increase the number in `"1-${N_BATCHES}%15"`
Monitor the queue and outputs:
```bash
watch -n 'squeue -u "${USER_NAME}"'
ls -lh "${PID_DIR}/archives/sca${SCA_2}/"
```

When finished, packaged `.tar.gz` archives (`*_lightcurves.tar.gz`, `*_figures.tar.gz`, `*_logs.tar.gz`) are stored in `${PID_DIR}/archives/sca${SCA_2}/` and single FITS/PNG/log files are cleaned automatically.

---

## Step 8 (Optional): Push Archives to an S3 Bucket

### Option A: Using `aws s3 sync` from `${PID_DIR}/archives`
```bash
aws s3 sync "${PID_DIR}/archives/sca${SCA_2}/" "s3://<your-bucket>/<prefix>/pid${PID_5}/sca${SCA_2}/" \
    --exclude "*.tmp.*"
```

### Option B: Using `run_batch_local.sh --push-only --push-s3` (Mounted S3 Path)
If your S3 bucket is mounted locally on SMDC (e.g. `/mnt/smdc-rom-com-ops/rrn-ops/${USER_NAME}` also accessible from the RRN-ROMCOM group):
```bash
for f in "${PID_DIR}/batches/targets_pid${PID_5}_sca${SCA_2}_batch"*.txt; do
    bash trexs-pipe/run_batch_local.sh --smdc \
        -f "$f" \
        -p "${PID}" -d "${SCA}" -b "${FILTER}" \
        --data-dir "${DATA_DIR}" \
        --output-base-dir "${DATA_DIR}" \
        --push-only --push-s3 \
        --s3-dest-dir "/mnt/smdc-rom-com-ops/rrn-ops/${USER_NAME}"
done
```
