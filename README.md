# Roman WFI Catalog Light Curve Pipeline

High-throughput, parallel light curve extraction pipeline for Roman Space Telescope WFI calibrated L2 images, supporting both direct PRF/aperture photometry and BlotBlob Difference Image Analysis (DIA).

This workflow uses a modular pipeline:
0. **L2 Product List Precomputation (Optional)**: [`precompute_products_l2.py`](precompute_products_l2.py) queries MAST in paginated chunks (`page_size=50`) across WFI detectors and caches `<pid_dir>/l2_prodlists/products_l2_pid<PID:05d>_wfi<DD>_<filter>.csv` (and optional `.parquet`) with all execution plans combined and an `s3_uri` column for public AWS S3 products (`s3://stpubdata/roman/public/<pid>/L2/<filename>`), so `roman-lcs` can filter by `execution_plan` locally without re-querying MAST.
1. **Target & Batch Generation**: [`generate_target_list.py`](generate_target_list.py) uses [`roman_lcs.catalog`](../roman-lcs/src/roman_lcs/catalog.py) to load local `MATCHUP.MASTER.XYM` (default), CSV, Parquet, or MAST L4 (`--l4`) catalogs, filters out-of-bounds sources (and optional AB magnitude ranges via `--mag-min` / `--mag-max`, with optional `--random-sample`), assigns dynamic cutout dimensions ($25 \times 25$ px by default, $31 \times 31$ px for bright stars $F146 < 18.0$ AB mag or flux equivalent), and flags sample sources for diagnostic plotting.
2. **Execution & Extraction**:
   - **Multi-Target Batch Extraction (Local & SMDC Compute Node)** (Recommended for multi-core local or interactive SMDC nodes): [`run_batch_local.sh`](run_batch_local.sh) calls [`extract_batch_lightcurves.py`](../roman-lcs/src/roman_lcs/scripts/extract_batch_lightcurves.py), which uses `roman_cuts.com.make_cutout` to open each ASDF exposure **only once per batch** of $N$ targets and distributes vectorized PRF, aperture, and optional DIA (`--do-dia`) extraction across single-threaded CPU workers. Supports `--env local` (default) and `--env smdc` / `--smdc` (direct AWS S3 streaming from `s3://stpubdata/...` for public L2s + separate input/output roots + optional `--package` / `--push-s3`).
   - **HPC / Slurm Cluster**: [`run_pipeline_slurm.sh`](run_pipeline_slurm.sh) is a Slurm wrapper around [`run_batch_local.sh`](run_batch_local.sh) (`--smdc --do-dia --use-dumo --package`) running on a `mem-lg` node (`8` CPUs, `96GB` RAM, `3h` walltime) per batch file, and [`run_pipeline_slurm_array.sh`](run_pipeline_slurm_array.sh) submits all `253` batches (`--array=1-253%15`).
3. **Summary Catalog Aggregation**: [`process_lightcurve_summary.py`](process_lightcurve_summary.py) aggregates extracted `trexs_roman_wfi_*_lc.fits` metrics, headers, and frame offsets into summary Parquet catalogs and `dx/dy` drift `.npz` archives.

---

## Directory Structure & Products

```text
trexs-pipeline/
├── README.md                      # Documentation
├── precompute_products_l2.py      # Stage 0: precompute paginated MAST L2 product lists per detector
├── generate_target_list.py        # Stage 1: catalog parser, footprint filter & target/batch generator
├── run_batch_local.sh             # Stage 2a: multi-target batch extractor (local host or SMDC compute node)
├── run_pipeline_slurm.sh          # Stage 2b: Slurm batch wrapper around run_batch_local.sh (SMDC HPC)
├── run_pipeline_slurm_array.sh    # Stage 2c: Slurm job array wrapper for batches 0001..0253 (%15)
├── process_lightcurve_summary.py  # Stage 3: aggregate FITS metrics into summary Parquet + dx/dy NPZ
├── batches/                       # Chunked target batch files (targets_pid01055_sca02_batch0001.txt, ...)
└── targets_pid1055_sca02.txt      # Full target list

<output-base-dir>/pid<PID:05d>/
├── lightcurves/sca<SCA:02d>/[batch<NNNN>/]
│   └── trexs_roman_wfi_pid<pid>_wfi<SCA:02d>_<FILTER>_<source_id>_lc.fits
├── figures/sca<SCA:02d>/[batch<NNNN>/]
│   └── trexs_roman_wfi_pid<pid>_wfi<SCA:02d>_<FILTER>_<source_id>_fig.png
└── logs/sca<SCA:02d>/[batch<NNNN>/]
    └── trexs_roman_wfi_pid<pid>_wfi<SCA:02d>_<FILTER>_<source_id>_log.log
```

> **`{source_id}` Naming Rule**: Uses the catalog `source_id` / `roman_source_id` with any leading `ROMAN` prefix removed (e.g., `J164106.15+362739.4`). When a catalog has no source ID column (such as `MATCHUP.MASTER.XYM` or L4 Parquet), `J{HHMMSS.ss}{signDDMMSS.s}` IAU coordinates are generated automatically.

---

## Workflow Walkthrough

### Step 0: Precompute L2 Product Lists (`precompute_products_l2.py`)

For large programs/filters such as PID `1055` `F146` (thousands of exposures), querying MAST `products_l2` at runtime for every batch job can hit MAST pagination/rate limits. [`precompute_products_l2.py`](precompute_products_l2.py) pre-fetches paginated `products_l2` tables via `roman_cuts.com.query_mast_files` (`execution_plan=None`, `page_size=50`) and saves one combined table per detector containing all execution plans:

```text
<pid_dir>/l2_prodlists/products_l2_pid<PID:05d>_wfi<DD>_<filter>.csv
```

When `roman-lcs` loads this file (or when passed via `--image-list`), it filters rows by the requested `execution_plan` locally and skips querying MAST. Existing non-empty files are skipped unless `--overwrite` is set.

#### Examples:
```bash
# Precompute F146 L2 product lists for all 18 WFI detectors (PID 1055)
python trexs-pipeline/precompute_products_l2.py \
    --pid 1055 \
    --filter F146 \
    --detector all \
    --workers 2

# Precompute a single detector or range and also write Parquet
python trexs-pipeline/precompute_products_l2.py \
    --pid 1055 \
    --filter F146 \
    --detector 1-4 \
    --parquet \
    --overwrite

# SMDC host node targeting /home/jimartin/romcom/pid01055/l2_prodlists/
python trexs-pipeline/precompute_products_l2.py \
    --pid 1055 \
    --filter F146 \
    --detector all \
    --data-dir /home/jimartin/romcom \
    --workers 2
```

#### CLI Options for `precompute_products_l2.py`:
| Flag | Description | Default |
| :--- | :--- | :--- |
| `--pid PID` | Roman Program ID | `1055` |
| `--filter FILTER` | Roman WFI filter | `F146` |
| `--detector SPEC` | Detector(s): `'all'`, `'2'`, `'WFI02'`, `'1-4'`, or `'1,2'` | `all` |
| `--data-dir DIR` | Base/PID data directory passed to `resolve_pid_dir` | Auto-resolved (`resolve_pid_dir`) |
| `--output-dir DIR` | Output folder for product list files | `<pid_dir>/l2_prodlists` |
| `--page-size N` | MAST pagination chunk size | `50` |
| `-j, --workers N` | Concurrent detector query threads | `2` |
| `--parquet` | Also write `.parquet` alongside `.csv` | `false` |
| `--overwrite` | Overwrite existing product list files | `false` |

---

### Step 1: Generate Target Lists or Batches (`generate_target_list.py`)

#### Catalog Source Options
- **Default (Local `MATCHUP.MASTER.XYM`)**: Automatically searches `pid<PID>/catalogs/` for `MATCHUP.MASTER.XYM` (or `*.xym` / `*.XYM`).
- **Explicit Local File (`--catalog FILE`)**: Supports `MATCHUP.MASTER.XYM`, CSV, or Parquet files (format auto-detected by extension, or selectable with `--catalog-type {csv,xym,parquet,l4}`).
- **MAST L4 Archive (`--l4`)**: Queries MAST for the L4 catalog matching the reference L2 exposure ASDF filename (authenticates via `MAST_API_TOKEN`, `<data-dir>/.mast_token.txt`, or `~/.mast_token`). Cannot be combined with `--catalog`.

#### Full Target List Example (Default `MATCHUP.MASTER.XYM`):
```bash
python trexs-pipeline/generate_target_list.py \
    --pid 1055 \
    --sca 2 \
    --filter F146 \
    --safe-margin 25 \
    --bright-mag 18.0 \
    --bright-size 31 \
    --default-size 25 \
    --n-plots 100
```

If running the above command in the SMDC from a host node, run this:
```bash
set -a && source /home/jimartin/trexs/env_config/romcom_config.env && set +a
export ROMAN_ENV="smdc"

python trexs-pipeline/generate_target_list.py \
    --pid 1055 \
    --sca 2 \
    --filter F146 \
    --data-dir /home/jimartin/romcom \
    --catalog /home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --batch \
    --batch-size 1000 \
    --output-dir /home/jimartin/trexs/trexs-pipeline/pid01055-1 \
    --plot-prob 0.002 \
    --default-size 25 \
    --bright-size 31 \
    --safe-margin 25
```


#### Batch Generation Examples:
```bash
# 1. Default local MATCHUP.MASTER.XYM -> 1,000-target batches
python trexs-pipeline/generate_target_list.py \
    --pid 1055 --sca 2 --filter F146 \
    --batch --batch-size 1000 --plot-prob 0.001 \
    --output-dir trexs-pipeline/batches

# 2. Random 500-target batch within AB magnitude range [18, 21]
python trexs-pipeline/generate_target_list.py \
    --pid 1055 --sca 2 --filter F146 \
    --mag-min 18 --mag-max 21 --random-sample \
    --batch --batch-size 500 --max-batches 1 \
    --keyword mag18_21 --output-dir trexs-pipeline/batches

# 3. Explicit local CSV catalog
python trexs-pipeline/generate_target_list.py \
    --pid 1055 --sca 2 --filter F146 \
    --catalog 01055_sca02_clean_export.csv \
    --batch --batch-size 1000 --output-dir trexs-pipeline/batches

# 4. Remote MAST L4 catalog matched to reference ASDF exposure
python trexs-pipeline/generate_target_list.py \
    --pid 1055 --sca 2 --filter F146 \
    --l4 \
    --batch --batch-size 1000 --output-dir trexs-pipeline/batches
```

#### Near-Border Target Batches:
To extract stars inside active pixels ($0 \le x, y < 4088$) within `--safe-margin` of the detector edge:
```bash
python trexs-pipeline/generate_target_list.py \
    --pid 1055 --sca 2 --filter F146 \
    --border-only --batch --batch-size 500 \
    --keyword near_border --output-dir trexs-pipeline/batches
```
Batch filenames are formatted with 4-digit zero-padded indices (e.g., `targets_pid01055_sca02_batch0001.txt`, `targets_pid01055_sca02_near_border_batch0001.txt`), with schema:
```text
# ra dec cutout_size plot_flag target_id
250.344836 36.514944 25 0 ROMAN_J164122.76+363053.7b
250.291135 36.461717 31 1 ROMAN_J164109.87+362742.1b
```

#### What this step does:
- Resolves and normalizes catalog columns (`source_id`, `ra`, `dec`, `{band}_ab_mag`, `{band}_inst_mag`, `{band}_flux` in DN/s) via `roman_lcs.catalog.load_catalog`.
- Evaluates the active detector footprint using reference exposure WCS and filters sources using `--safe-margin` (default: 25 px; or `--border-only` for edge stars).
- Optionally filters by standardized `{band}_ab_mag` via `--mag-min` / `--mag-max`, and shuffles candidate targets reproducibly (`--random-sample` with `--seed`) before applying `--max-targets` or batch chunking.
- Assigns cutout size from AB magnitude `< --bright-mag` (default: `18.0`) or equivalent L2 DN/s flux threshold when only instrumental magnitudes (`XYM`) exist (`31 × 31` px bright vs `25 × 25` px faint).
- Randomly flags stars (`plot_flag = 1`) for 5×3 diagnostic figures (`_fig.png`).

---

### Step 2: High-Performance Batch Extraction (Local & SMDC Compute Node) (`run_batch_local.sh`)

For multi-core local runs or interactive sessions on an SMDC compute node, [`run_batch_local.sh`](run_batch_local.sh) invokes [`extract_batch_lightcurves.py`](../roman-lcs/src/roman_lcs/scripts/extract_batch_lightcurves.py) using the `roman-trexs-uv` Python environment (detected automatically from the active environment, `${HOME}/miniforge3`, `${HOME}/miniconda3`, `${HOME}/anaconda3`, or local macOS paths).

#### Key Features
1. **Multi-Target ASDF I/O**: Opens each L2 exposure **once** per batch and slices all pending targets simultaneously via `roman_cuts.com.make_cutout`.
2. **Local vs. SMDC Mode (`--env local` / `--smdc`)**:
   - **`--local` (default)**: Reads inputs and writes outputs under `/Users/jimartin/Work/ROMAN/data/romcom/pid<PID:05d>/` using local L2 files (or MAST fallback if none exist locally).
   - **`--smdc` (`--env smdc`)**: Exports `ROMAN_ENV=smdc`, sources `MAST_API_TOKEN` from `/home/jimartin/trexs/env_config/romcom_config.env`, streams L2 exposures directly from MAST (`--mast-l2` + `MastMissions.read_product`), reads catalogs and ePSFs from `/home/jimartin/romcom/pid<PID:05d>/`, and writes light curves, logs, and figures to `/data/jimartin/romcom/pid<PID:05d>/`.
3. **Vectorized Photometry & Optional DIA (`--do-dia`)**: Extracts direct PRF photometry, SNR-optimal and circular (default `3 px`) apertures, and optionally BlotBlob DIA photometry (`--do-dia`), reporting scatter metrics in parts per thousand (`ppt`) and storing FITS metadata (`MISSION`, `INSTRUME`, `PID`, `EXECPLAN`, `SCA`, `FILTER`, `TARGETID`, `RA_OBJ`, `DEC_OBJ`, `CATFILE`).
4. **5×3 Diagnostic Figures (`_fig.png`)**: For `plot_flag = 1` targets, plots metadata card, `plot_img_aperture` cutout + `aperture_snr` overlay, log-bitmask DQ mask, PRF scene model flux, average residual, oversampled ePSF, DIA reference + difference epoch, residual histograms, and shared-time direct/DIA light curves.
5. **Strict Skip Policy**: Skips targets whose `trexs_roman_wfi_pid<pid>_wfi<SCA:02d>_<FILTER>_<source_id>_lc.fits` already exists unless `--overwrite` is given.

#### Example Usage:
```bash
# Local workstation batch extraction with DIA enabled
bash trexs-pipeline/run_batch_local.sh \
    -f trexs-pipeline/batches/targets_pid01055_sca02_batch0001.txt \
    -j 8 \
    --cutout-workers 8 \
    -p 1055 \
    -d 2 \
    -b F146 \
    --do-dia

# SMDC compute node (MAST L2 streaming + /home inputs + /data outputs + S3 tarball push)
bash trexs-pipeline/run_batch_local.sh --smdc \
    -f /home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_batch0001.txt \
    --catalog /home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    -p 1055 \
    -d 2 \
    -b F146 \
    -j 32 \
    --cutout-workers 16 \
    --do-dia \
    --push-s3

# Package and push an already-completed SMDC batch to the S3 mount without re-running Python
bash trexs-pipeline/run_batch_local.sh --smdc \
    -f /home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_batch0001.txt \
    --push-only

# Quick test limited to 5 exposures and 10 targets
bash trexs-pipeline/run_batch_local.sh \
    -f trexs-pipeline/batches/targets_pid01055_sca02_batch0001.txt \
    -j 4 \
    --cutout-workers 4 \
    --max-files 5 \
    --max-targets 10 \
    --do-dia \
    --overwrite
```

*(Direct Python CLI equivalent uses `extract_batch_lightcurves.py` / `roman-lc-batch` with `--smdc`, `--output-data-dir`, `--mast-l2`, and `--env-file`.)*

#### CLI Options for `run_batch_local.sh`:
| Flag | Description | Default |
| :--- | :--- | :--- |
| `-f, --file FILE` | Path to batch target list text file (**required**) | |
| `--env MODE` | Execution environment (`local` or `smdc`) | `local` |
| `--smdc` | Shortcut for `--env smdc` (SMDC input/output roots, MAST L2, token env file) | `false` |
| `--local` | Shortcut for `--env local` | `true` |
| `-j, --jobs N` | Number of parallel single-CPU worker processes (`OMP/MKL=1`) | `8` |
| `--cutout-workers N` | Number of concurrent I/O threads for `make_cutout` | `8` |
| `-p, --pid PID` | Program ID number | `1055` |
| `-d, --detector SCA` | Detector / SCA integer (1–18) | `2` |
| `-b, --filter FILTER` | Filter name | `F146` |
| `--execution-plan N` | Roman execution plan number used for L2 query/filtering | `1` |
| `--catalog FILE` | Path to source catalog file (CSV, XYM, Parquet, or `mast`) | `<data-dir>/pid<PID:05d>/catalogs/MATCHUP.MASTER.XYM` if present, else auto-detected |
| `--epsf FILE` | Path to photutils ePSF model FITS file, or `crds` to fetch from Roman CRDS | Auto-detected under `<data-dir>/pid<PID:05d>/epsf/` |
| `--image-list FILE` | Path to text file with L2 image paths | Auto-detected |
| `--mast-l2` / `--no-mast-l2` | Force querying & streaming L2 exposures via MAST (`--no-mast-l2` uses local ASDFs) | Enabled in `--smdc`; auto fallback in `local` |
| `--env-file FILE` | Env/token file setting `MAST_API_TOKEN` | `/home/jimartin/trexs/env_config/romcom_config.env` (`smdc`) |
| `--data-dir DIR` | Input data root containing catalogs, ePSFs, and optional local ASDFs | `/Users/jimartin/Work/ROMAN/data/romcom` (`local`), `/home/jimartin/romcom` (`smdc`) |
| `--output-base-dir DIR` | Base output root for `pid<PID:05d>/{lightcurves,logs,figures}` | `<data-dir>` (`local`), `/data/jimartin/romcom` (`smdc`) |
| `-o, --output-dir DIR` | Explicit destination folder for FITS files | `<output-base-dir>/pid<PID:05d>/lightcurves/sca<SCA:02d>/<batch>` |
| `--log-dir DIR` | Explicit destination directory for per-target `_log.log` files | `<output-base-dir>/pid<PID:05d>/logs/sca<SCA:02d>/<batch>` |
| `--figure-dir DIR` | Explicit destination directory for `_fig.png` diagnostic plots | `<output-base-dir>/pid<PID:05d>/figures/sca<SCA:02d>/<batch>` |
| `--max-files N` | Limit number of L2 exposures | All |
| `--max-targets N` | Limit number of targets extracted from the batch file | All |
| `--overwrite` | Overwrite existing FITS files (default skips completed) | `false` |
| `--do-dia` / `--no-do-dia` | Enable or disable BlotBlob DIA photometry | Disabled (`--no-do-dia`) |
| `--use-dumo` / `--no-use-dumo` | Also run `data + dumo` extraction with Roman DQ jump masking (appended with `dumo_` prefix in `self.lcs` / `DUMO_*` FITS columns) | Disabled (`--no-use-dumo`) |
| `--package` | Package `lightcurves` (`*.fits`), `figures` (`*.png`), and `logs` (`*.log`/`*.txt`) into per-type `.tar.gz` archives (`<batch_tag>/<files>`) and remove verified single source files | `false` |
| `--push-s3` / `--no-push-s3` | Opt-in: create verified `.tar.gz` archives, copy to `<s3-dest-dir>/pid<PID:05>/sca<SCA:02>/`, verify byte sizes, and remove both single files and staged `.tar.gz` archives | `false` |
| `--push-only` | Skip Python extraction and run `--package --push-s3` on an existing batch directory | `false` |
| `--s3-dest-dir DIR` | S3 mount base root for batch tarballs | `/mnt/smdc-rom-com-ops/rrn-ops/jimartin` |
| `--archive-dir DIR` | Local staging folder for `.tar.gz` archives prior to S3 copy | `<output-base-dir>/pid<PID:05>/archives/sca<SCA:02>` |
| `--keep-archives` | Keep local staging `.tar.gz` files after pushing to S3 | `false` (deleted after verified push) |
| `--keep-files` | Keep individual FITS, PNG, and log/txt files after tarball verification | `false` (deleted after verification) |
| `--dry-run-s3` | Stage `.tar.gz` files locally and print S3 push/cleanup targets without writing to `/mnt` or deleting files | `false` |

#### Using Roman CRDS ePSF Models (`--epsf crds`)

Instead of a local `photutils` FITS ePSF, you can pass `--epsf crds` to fetch the operational `epsf` reference file (`EpsfRefModel` ASDF) from STScI's [Roman CRDS](https://roman-crds.stsci.edu/static/users_guide/index.html) archive (`roman-epsf[crds]`):

- **Environment variables** (set automatically to defaults if unset, or configure explicitly—especially on SMDC compute nodes with shared/local cache paths):
  ```bash
  export CRDS_SERVER_URL="https://roman-crds.stsci.edu"
  export CRDS_OBSERVATORY="roman"
  export CRDS_PATH="${HOME}/data/crds_cache"   # defaults to ~/.crds_cache if unset
  ```
- **How it works in batch mode**: `extract_batch_lightcurves.py` queries CRDS once in the parent process using the reference L2 exposure's detector, filter, and `start_time`, pre-slices `(defocus=0, spectral_type="G2V")` into a 3D `GriddedPSFModel` shared across workers, and interpolates a local 2D `ImagePSF` at each target's detector `(x, y)` position.

```bash
# Batch extraction using Roman CRDS ePSF
bash trexs-pipeline/run_batch_local.sh \
    -f trexs-pipeline/batches/targets_pid01055_sca02_batch0001.txt \
    -p 1055 -d 2 -b F146 \
    --epsf crds \
    -j 8 --do-dia

# Single-target extraction using Roman CRDS ePSF
roman-lc-extract \
    --ra 250.3565 --dec 36.4925 \
    --pid 1055 --filter F146 --detector 2 \
    --epsf crds --do-dia --plot
```

---

### Step 3: Running on SMDC (NASA AWS Slurm Cluster)

Use [`run_pipeline_slurm.sh`](run_pipeline_slurm.sh) to submit a single batch file as a Slurm job (or [`run_pipeline_slurm_array.sh`](run_pipeline_slurm_array.sh) for a Slurm job array across all `253` batches). It unpacks `/home/jimartin/trexs/env_config/conda_env_roman-trexs-uv.tar.gz` into node-local storage (`$TMPDIR/$USER/roman-trexs-uv_<jobid>`, falling back to `/tmp`), activates it with `conda-unpack`, delegates execution to [`run_batch_local.sh`](run_batch_local.sh) with `--smdc` and `--package`, and removes the staged local environment on exit:
- Uses SMDC input defaults (`/home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM`, photutils ePSF in `/home/jimartin/romcom/pid01055/epsf/`, MAST token in `/home/jimartin/trexs/env_config/romcom_config.env`, and direct AWS S3 streaming from `s3://stpubdata/roman/public/<pid>/L2/...` for public L2 ASDFs to avoid MAST HTTP `429` rate limits).
- Enables BlotBlob DIA (`DO_DIA=1`, override with `--export=ALL,DO_DIA=0`) and `data + dumo` extraction (`USE_DUMO=1`, override with `--export=ALL,USE_DUMO=0`) by default.
- Writes outputs under `/data/jimartin/romcom/pid01055/`, packages `lightcurves`, `figures`, and `logs` into `.tar.gz` archives under `/data/jimartin/romcom/pid01055/archives/sca02/`, **does not push to S3**, and deletes individual FITS/PNG/log files after validating each tarball.

#### Slurm Resource Allocation (`run_pipeline_slurm.sh` / `run_pipeline_slurm_array.sh`):
```bash
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem=96GB
#SBATCH --time=03:00:00
#SBATCH --partition=mem-lg
#SBATCH --job-name=trexes-lc-extraction-batchNNNN
#SBATCH --output=/data/jimartin/romcom/pid01055/logs/sca02/slurm-%x-%j.out
#SBATCH --error=/data/jimartin/romcom/pid01055/logs/sca02/slurm-%x-%j.err
```

#### Submitting a Slurm Job or Array:
Run a single batch job:
```bash
sbatch trexs-pipeline/run_pipeline_slurm.sh /home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_batch0001.txt
```

Submit the full 253-batch Slurm array (15 concurrent jobs on `mem-lg`):
```bash
sbatch trexs-pipeline/run_pipeline_slurm_array.sh
```

---

### Step 4: Summary Catalog Aggregation (`process_lightcurve_summary.py`)

After extraction finishes, run [`process_lightcurve_summary.py`](process_lightcurve_summary.py) to index all `trexs_roman_wfi_pid<pid>_wfi<SCA:02d>_*_<source_id>_lc.fits` files (ignoring legacy `_ra..._dec..._lc.fits` or `<target_id>_lc.fits` files), join catalog columns via `roman_lcs.catalog.load_catalog`, and write:
- `romcom_pid<PID:05d>_sca<SCA:02d>_lcs_summary.parquet`
- `romcom_pid<PID:05d>_sca<SCA:02d>_dx_dy_time.npz`

```bash
python trexs-pipeline/process_lightcurve_summary.py --pid 1055 --sca 2 --workers 16
```

---

## Quick Testing / Dry-Run Example

```bash
# 1. Generate a 5-target test batch
python trexs-pipeline/generate_target_list.py \
    --pid 1055 --sca 2 \
    --max-targets 5 --plot-prob 0.4 \
    --batch --output-dir /tmp/test_batches

# 2. Run local batch extraction limited to 10 exposures with DIA enabled
bash trexs-pipeline/run_batch_local.sh \
    -f /tmp/test_batches/targets_pid01055_sca02_batch0001.txt \
    -j 2 --cutout-workers 2 --max-files 10 \
    --data-dir /Users/jimartin/Work/ROMAN/data/romcom \
    --do-dia --overwrite
```
Outputs under `/Users/jimartin/Work/ROMAN/data/romcom/pid01055/`:
- Light curve FITS: `lightcurves/sca02/batch0001/trexs_roman_wfi_pid1055_wfi02_F146_<source_id>_lc.fits`
- Diagnostic plots: `figures/sca02/batch0001/trexs_roman_wfi_pid1055_wfi02_F146_<source_id>_fig.png`
- Execution logs: `logs/sca02/batch0001/trexs_roman_wfi_pid1055_wfi02_F146_<source_id>_log.log`
