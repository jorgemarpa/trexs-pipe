# `trexs-pipe` CLI & Script Reference

Reference documentation for all Python and Bash scripts in `trexs-pipe`, organized by script. For an end-to-end SMDC walkthrough, see [howt_to_run_smdc.md](howt_to_run_smdc.md).

---

## 1. `precompute_products_l2.py`

### Purpose
Queries MAST in paginated chunks (`page_size=50`) across Roman WFI detectors for calibrated Level-2 (`_cal.asdf`) exposures and caches one combined CSV (and optional Parquet) per detector under `<pid_dir>/l2_prodlists/products_l2_pid<PID:05d>_wfi<DD>_<filter>.csv`. All execution plans are stored together with an `s3_uri` column (`s3://stpubdata/roman/public/<pid>/L2/<filename>`) for `PUBLIC` products so `roman-lcs` and `roman-epsf` can filter by `execution_plan` locally without re-querying MAST.

### Arguments

| Flag | Description | Default |
| :--- | :--- | :--- |
| `--pid PID` | Roman Program ID | `1055` |
| `--filter FILTER` | Roman WFI filter name | `F146` |
| `--detector DETECTOR` | Detector(s): `'all'`, `'2'`, `'1-4'`, `'1,2'` | `all` |
| `--data-dir DIR` | Base or PID data directory (`resolve_pid_dir`) | `None` |
| `--output-dir DIR` | Output directory for product list files | `<pid_dir>/l2_prodlists` |
| `--page-size N` | MAST pagination chunk size | `50` |
| `--workers, -j N` | Concurrent detector query threads | `2` |
| `--parquet` | Also write `.parquet` alongside `.csv` | `false` |
| `--overwrite` | Overwrite existing product list files | `false` |

### Examples

```bash
# Local: precompute WFI02 F146 into local data directory
python trexs-pipe/precompute_products_l2.py \
    --pid 1055 --filter F146 --detector 2 \
    --data-dir /Users/jimartin/Work/ROMAN/data/romcom

# SMDC: precompute all 18 detectors into shared PID folder
python trexs-pipe/precompute_products_l2.py \
    --pid 1055 --filter F146 --detector all \
    --output-dir /data/${USER}/romcom/pid01055/l2_prodlists \
    --workers 2
```

---

## 2. `generate_target_list.py`

### Purpose
Loads a source catalog (`MATCHUP.MASTER.XYM` by default, CSV, Parquet, or remote MAST L4 via `--l4`) using `roman_lcs.catalog.load_catalog`, evaluates the active WFI detector footprint via reference exposure GWCS, optionally filters by AB magnitude range (`--mag-min` / `--mag-max`), assigns dynamic cutout dimensions ($31 \times 31$ px for bright stars below `--bright-mag`, $25 \times 25$ px otherwise), and exports either a single target list or chunked batch files (`# ra dec cutout_size plot_flag target_id`).

### Arguments

| Flag | Description | Default |
| :--- | :--- | :--- |
| `--pid PID` | Roman Program ID | `1055` |
| `--sca SCA` | Detector / SCA integer (`1`–`18`) | `2` |
| `--filter FILTER` | Filter name | `F146` |
| `--execution-plan N` | Roman execution plan number | `1` |
| `--data-dir DIR` | Root data directory containing `pid<PID>/` | `/Users/jimartin/Work/ROMAN/data/romcom` |
| `--catalog FILE` | Local catalog path or filename (CSV, XYM, Parquet) | Auto-discovered `MATCHUP.MASTER.XYM` |
| `--catalog-type {csv,xym,parquet,l4}` | Catalog type to auto-discover when `--catalog` is omitted | `xym` |
| `--l4` | Fetch remote MAST L4 catalog matching reference L2 exposure | `false` |
| `--batch` / `--no-batch` | Enable chunked batch output mode | `false` |
| `-o, --output FILE` | Output target text file (full mode) | `trexs-pipe/targets_pid<PID:05d>_sca<SCA:02d>.txt` |
| `--output-dir DIR` | Output directory for batch files (batch mode) | `trexs-pipe/batches/` |
| `--batch-size N` | Number of targets per batch file | `1000` |
| `--max-batches N` | Maximum number of batch files to write | All |
| `--safe-margin, --edge-buffer N` | Safe margin in pixels from detector edges (`0` to disable) | `25` |
| `--border-only` / `--no-border-only` | Select only stars inside `0 <= x,y < det_shape` within `--safe-margin` | `false` |
| `--keyword STR` | Extra tag inserted into output filenames (e.g., `mag18_21`) | `None` |
| `--bright-mag FLOAT` | AB magnitude threshold below which stars get `--bright-size` | `18.0` |
| `--bright-size N` | Cutout size in pixels for bright stars (`mag < bright_mag`) | `31` |
| `--default-size N` | Cutout size in pixels for fainter stars | `25` |
| `--n-plots N` | Exact number of random diagnostic stars (`plot_flag=1`) in full mode | `100` |
| `--plot-prob FLOAT` | Bernoulli probability for `plot_flag=1` (batch mode) | `0.001` |
| `--seed N` | Random seed for reproducible plot and target sampling | `42` |
| `--mag-min FLOAT` | Minimum AB magnitude filter (inclusive) | `None` |
| `--mag-max FLOAT` | Maximum AB magnitude filter (inclusive) | `None` |
| `--random-sample` | Shuffle filtered targets with `--seed` before `--max-targets` or batching | `false` |
| `--max-targets N` | Limit total number of exported targets | All |

### Examples

```bash
# Local: random 500-target batch within F146 AB mag [18, 21]
python trexs-pipe/generate_target_list.py \
    --pid 1055 --sca 2 --filter F146 \
    --mag-min 18 --mag-max 21 --random-sample \
    --batch --batch-size 500 --max-batches 1 \
    --keyword mag18_21 --output-dir trexs-pipe/batches

# SMDC: full 500-target batch set using shared catalog
python trexs-pipe/generate_target_list.py \
    --pid 1055 --sca 2 --filter F146 \
    --data-dir /data/${USER}/romcom \
    --catalog /data/${USER}/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --batch --batch-size 500 \
    --output-dir /data/${USER}/romcom/pid01055/batches
```

---

## 3. `build_epsf_library.sh`

### Purpose
Bash wrapper around `roman-epsf/src/roman_epsf/scripts/build_program_epsf.py` to build a global `photutils` ePSF library across Roman WFI detectors using MAST L4 catalogs, `stpsf` warm-starting, per-CCD diagnostic plots, and the 18-detector WFI focal-plane mosaic.

> **Note**: `build_program_epsf.py` / `roman-epsf-build` is **only available when `roman-lcs` is installed** alongside `roman-epsf[cli]`.

### Arguments

| Flag | Description | Default |
| :--- | :--- | :--- |
| `--local` | Use local workstation paths | `true` |
| `--smdc` | Use SMDC paths, `--mast-l2`, and `romcom_config.env` | `false` |
| `--env MODE` | Execution environment (`local` or `smdc`) | `local` |
| `-p, --pid PID` | Roman Program ID | `1055` |
| `-b, -f, --filter FILTER` | WFI filter name | `F146` |
| `-d, --detector SPEC` | Detector(s): `'all'`, `'2'`, `'1-4'`, `'1,2'` | `all` |
| `--execution-plan N` | Roman execution plan number | `1` |
| `-j, --jobs, --workers N` | Parallel detector workers | `6` |
| `--worker-backend BACKEND` | Parallel backend (`process` or `thread`) | `process` |
| `--data-dir DIR` | Input data directory | `/Users/jimartin/Work/ROMAN/data/romcom` (`local`), `/home/jimartin/romcom` (`smdc`) |
| `--output-data-dir DIR` | Output base directory for `epsf/` and `figures/epsf/` | `<data-dir>` (`local`), `/home/jimartin/romcom` (`smdc`) |
| `--env-file FILE` | Env file setting `MAST_API_TOKEN` | `/home/jimartin/trexs/env_config/romcom_config.env` (`smdc`) |
| `--python BIN` | Explicit Python executable path | Auto-detected `roman-trexs-uv` |

*(Any extra flags after `--` are forwarded directly to `build_program_epsf.py`, e.g., `--catalog`, `--oversampling`, `--smoothing-kernel`, `--n-exposures`.)*

### Examples

```bash
# Local: build all 18 detectors with 6 parallel workers
bash trexs-pipe/build_epsf_library.sh --local -p 1055 -b F146 -j 6

# SMDC: build all 18 detectors into shared /data directory
bash trexs-pipe/build_epsf_library.sh --smdc -p 1055 -b F146 -j 6 \
    --data-dir /data/${USER}/romcom \
    --output-data-dir /data/${USER}/romcom
```

---

## 4. `run_batch_local.sh`

### Purpose
High-throughput batch light-curve extraction runner that invokes `roman-lcs`'s `extract_batch_lightcurves.py` (`roman_cuts.com.make_cutout` opens each ASDF once per batch and distributes single-threaded `LCExtractor` workers across targets). Supports local execution, SMDC direct S3 streaming (`s3://stpubdata/...`), BlotBlob DIA (`--do-dia`), `data + dumo` extraction (`--use-dumo`), tarball packaging (`--package`), and S3 mount uploads (`--push-s3`).

### Arguments

| Flag | Description | Default |
| :--- | :--- | :--- |
| `-f, --file FILE` | Path to batch target list text file (**required**) | — |
| `--env MODE` | Execution environment (`local` or `smdc`) | `local` |
| `--smdc` | Shortcut for `--env smdc` | `false` |
| `--local` | Shortcut for `--env local` | `true` |
| `-j, --jobs N` | Parallel single-CPU `LCExtractor` worker processes | `8` |
| `--cutout-workers N` | Concurrent I/O threads for `make_cutout` | `8` |
| `-p, --pid PID` | Program ID | `1055` |
| `-d, --detector SCA` | Detector / SCA integer (`1`–`18`) | `2` |
| `-b, --filter FILTER` | Filter name | `F146` |
| `--execution-plan N` | Roman execution plan number | `1` |
| `--catalog FILE` | Source catalog path (CSV, XYM, Parquet, or `'mast'`) | `<data-dir>/pid<PID:05d>/catalogs/MATCHUP.MASTER.XYM` if present |
| `--epsf FILE` | ePSF FITS path or `'crds'` | Auto-detected under `<data-dir>/pid<PID:05d>/epsf/` |
| `--image-list FILE` | Text file listing L2 ASDF paths | Auto-detected |
| `--mast-l2` / `--no-mast-l2` | Force querying MAST/S3 for L2 exposures | Enabled in `--smdc` |
| `--env-file FILE` | Env/token file setting `MAST_API_TOKEN` | `/home/jimartin/trexs/env_config/romcom_config.env` (`smdc`) |
| `--data-dir DIR` | Input data root (catalogs, ePSFs, optional local ASDFs) | `/Users/jimartin/Work/ROMAN/data/romcom` (`local`), `/home/jimartin/romcom` (`smdc`) |
| `--output-base-dir DIR` | Output root for `lightcurves/`, `logs/`, `figures/`, `archives/` | `<data-dir>` (`local`), `/data/jimartin/romcom` (`smdc`) |
| `-o, --output-dir DIR` | Explicit destination folder for light curve FITS | `<output-base-dir>/pid<PID:05d>/lightcurves/sca<SCA:02d>/<batch>` |
| `--log-dir DIR` | Explicit destination folder for per-target logs | `<output-base-dir>/pid<PID:05d>/logs/sca<SCA:02d>/<batch>` |
| `--figure-dir DIR` | Explicit destination folder for diagnostic PNGs | `<output-base-dir>/pid<PID:05d>/figures/sca<SCA:02d>/<batch>` |
| `--max-files N` | Limit number of L2 exposures | All |
| `--max-targets N` | Limit number of targets extracted from the batch file | All |
| `--overwrite` | Overwrite existing FITS files (default skips completed) | `false` |
| `--do-dia` / `--no-do-dia` | Enable or disable BlotBlob DIA photometry | `false` |
| `--use-dumo` / `--no-use-dumo` | Also run `data + dumo` extraction (`dumo_` prefix) | `false` |
| `--package` | Package FITS/PNG/logs into `.tar.gz` archives and delete individual files | `false` |
| `--push-s3` / `--no-push-s3` | Package and push `.tar.gz` archives to `--s3-dest-dir` | `false` |
| `--push-only` | Skip Python extraction and package/push an existing batch | `false` |
| `--s3-dest-dir DIR` | S3 mount base directory | `/mnt/smdc-rom-com-ops/rrn-ops/jimartin` (`smdc`) |
| `--archive-dir DIR` | Local staging directory for `.tar.gz` archives | `<output-base-dir>/pid<PID:05d>/archives/sca<SCA:02d>` |
| `--keep-archives` | Retain local `.tar.gz` archives after `--push-s3` | `false` |
| `--keep-files` | Retain individual FITS/PNG/log files after packaging | `false` |
| `--dry-run-s3` | Stage archives and print S3 push/cleanup actions without copying/deleting | `false` |

### Examples

```bash
# Local: quick test on 5 exposures and 10 targets with DIA and dumo
bash trexs-pipe/run_batch_local.sh \
    -f trexs-pipe/batches/targets_pid01055_sca02_batch0001.txt \
    -j 4 --cutout-workers 4 --max-files 5 --max-targets 10 \
    --do-dia --use-dumo --overwrite

# SMDC: interactive compute-node extraction with S3 L2 streaming and packaging
bash trexs-pipe/run_batch_local.sh --smdc \
    -f /data/${USER}/romcom/pid01055/batches/targets_pid01055_sca02_batch0001.txt \
    --catalog /data/${USER}/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --data-dir /data/${USER}/romcom --output-base-dir /data/${USER}/romcom \
    -p 1055 -d 2 -b F146 --execution-plan 1 \
    -j 8 --cutout-workers 32 --do-dia --use-dumo --package
```

---

## 5. `run_pipeline_slurm.sh`

### Purpose
Slurm single-batch wrapper for SMDC (`#SBATCH --partition=mem-lg`, `8` CPUs, `96GB` RAM, `3h` walltime). Stages a `conda-pack` environment into node-local `$TMPDIR` (`/tmp`), delegates execution to `run_batch_local.sh` with `--smdc`, `--do-dia`, `--use-dumo`, and `--package` (no S3 push), and cleans up the node-local environment on exit.

### Arguments & Environment Overrides

| Input / Env Var | Description | Default |
| :--- | :--- | :--- |
| `<batch_file_path>` or `-f, --file FILE` | Target batch `.txt` file (**required**) | — |
| `--execution-plan N` (or `EXECUTION_PLAN`) | Execution plan number | `1` |
| `PID` | Program ID | `1055` |
| `DETECTOR` | Detector / SCA integer | `2` |
| `FILTER` | Filter name | `F146` |
| `CATALOG_FILE` | Catalog path passed via `--catalog` | `/home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM` |
| `CONDA_PACK_TAR` | Path to `conda-pack` `.tar.gz` archive | `/home/jimartin/trexs/env_config/conda_env_roman-trexs-uv.tar.gz` |
| `NUM_WORKERS` | Extraction worker count | `${SLURM_CPUS_PER_TASK:-8}` |
| `CUTOUT_WORKERS` | Cutout I/O threads | `32` |
| `DO_DIA` | Enable BlotBlob DIA (`1` / `0`) | `1` |
| `USE_DUMO` | Enable `data + dumo` (`1` / `0`) | `1` |
| `[extra args]` | Additional flags forwarded to `run_batch_local.sh` | — |

### Examples

```bash
# Local: syntax check only (Slurm script targets SMDC)
bash -n trexs-pipe/run_pipeline_slurm.sh

# SMDC: submit a single batch job
sbatch trexs-pipe/run_pipeline_slurm.sh \
    /data/${USER}/romcom/pid01055/batches/targets_pid01055_sca02_batch0001.txt \
    --data-dir /data/${USER}/romcom --output-base-dir /data/${USER}/romcom
```

---

## 6. `run_pipeline_slurm_array.sh`

### Purpose
Slurm job-array wrapper (`#SBATCH --array=1-253%15` on `mem-lg`) that maps `SLURM_ARRAY_TASK_ID` to `targets_pid<PID_5>_sca<SCA_2>_batch<NNNN>.txt` under `BATCH_DIR` and delegates each array task to `run_pipeline_slurm.sh`.

### Arguments & Environment Overrides

| Input / Env Var | Description | Default |
| :--- | :--- | :--- |
| `PID` | Program ID | `1055` |
| `DETECTOR` | Detector / SCA integer | `2` |
| `BATCH_DIR` | Directory containing `targets_pid<PID_5>_sca<SCA_2>_batch<NNNN>.txt` | `/home/jimartin/trexs/trexs-pipe/pid<PID_5>-1` |
| `[extra args]` | Additional flags forwarded to `run_pipeline_slurm.sh` / `run_batch_local.sh` | — |

### Examples

```bash
# Local: syntax check only (Slurm script targets SMDC)
bash -n trexs-pipe/run_pipeline_slurm_array.sh

# SMDC: submit all 253 batches (15 concurrent jobs)
sbatch --export="ALL,BATCH_DIR=/data/${USER}/romcom/pid01055/batches,CATALOG_FILE=/data/${USER}/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM" \
    trexs-pipe/run_pipeline_slurm_array.sh \
    --data-dir /data/${USER}/romcom --output-base-dir /data/${USER}/romcom
```

---

## 7. `process_lightcurve_summary.py`

### Purpose
Aggregates extracted FITS light-curve metrics (`cdpp`, `rms`, `p2p`, `mad`, median fluxes, crowding, flux fraction, fit flags, DQ counts across standard, DIA, and `dumo` methods) and pointing drift (`PSF_DCOL`, `PSF_DROW`) into a summary Parquet catalog (`romcom_pid<PID:05d>_sca<SCA:02d>_lcs_summary.parquet`) and compressed drift archive (`romcom_pid<PID:05d>_sca<SCA:02d>_dx_dy_time.npz`). Streams `*lightcurves.tar.gz` archives directly in memory without extracting to disk, ignoring partial `*.tmp.*` files.

### Arguments

| Flag | Description | Default |
| :--- | :--- | :--- |
| `--pid PID` | Program ID | `1055` |
| `--sca SCA` | Detector / SCA integer (`1`–`18`) | `2` |
| `--smdc` | Use SMDC defaults (`/home/jimartin/romcom` catalogs, `/data/jimartin/romcom` archives) | `false` |
| `--data-dir DIR` | Root input directory for catalog lookup | `/Users/jimartin/Work/ROMAN/data/romcom` (`local`), `/home/jimartin/romcom` (`smdc`) |
| `--archives-dir DIR` | Directory containing `*lightcurves.tar.gz` archives (streamed in-memory) | `<output_base>/pid<PID:05d>/archives/sca<SCA:02d>` (`--smdc`) |
| `--lc-dir DIR` | Directory containing loose `*_lc.fits` files (fallback when no archives) | `<output_base>/pid<PID:05d>/lightcurves/sca<SCA:02d>` |
| `--catalog FILE` | Catalog file path | Auto-detected `MATCHUP.MASTER.XYM` |
| `--output-dir DIR` | Output directory for summary Parquet and `dx/dy` NPZ | `trexs-pipe/data/extraction` |
| `--workers N` | Parallel workers (`ProcessPool` for archives, `ThreadPool` for FITS) | `3` (`--smdc`), `16` (`local`) |
| `--max-files N` | Limit number of archives or FITS files to process | All |

### Examples

```bash
# Local: aggregate from local lightcurves or tar.gz archives
python trexs-pipe/process_lightcurve_summary.py \
    --pid 1055 --sca 2 \
    --archives-dir /Users/jimartin/Work/ROMAN/data/romcom/pid01055/smdc/archives \
    --output-dir /Users/jimartin/Work/ROMAN/data/romcom/pid01055/summaries/sca02

# SMDC: stream packaged .tar.gz archives in-memory from /data
python trexs-pipe/process_lightcurve_summary.py \
    --smdc --pid 1055 --sca 2 \
    --archives-dir /data/${USER}/romcom/pid01055/archives \
    --output-dir /data/${USER}/romcom/pid01055/summaries/sca02
```
