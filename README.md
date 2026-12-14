<!-- TRExS Logo Placeholder: replace with actual logo path when added -->
<!-- <p align="center"><img src="trexs_logo.png" alt="TRExS Logo" width="240"/></p> -->
<p align="center"><em>[ TRExS Logo Placeholder ]</em></p>

# `trexs-pipe` — Roman WFI Time-Domain Light Curve Pipeline

End-to-end, high-throughput photometric light-curve extraction pipeline for **Nancy Grace Roman Space Telescope** Wide Field Instrument (WFI) time-domain surveys, developed by the **TRExS** (Transiting Exoplanet & Stellar Survey) team.

`trexs-pipe` orchestrates four modular packages to go from calibrated Roman Level-2 (`_cal.asdf`) exposures and source catalogs to science-ready FITS light curves, diagnostic plots, and summary catalogs:

- **[`roman-cuts`](https://github.com/jorgemarpa/roman-cuts)** — Fast multi-target cutout extraction from local ASDFs, MAST API, or direct AWS S3 (`s3://stpubdata/...`).
- **[`roman-epsf`](https://github.com/jorgemarpa/roman-epsf)** — Global `photutils` / `stpsf` ePSF modeling, CRDS reference ePSFs, and Roman DQ bitmasking.
- **[`blot-blob`](https://github.com/jorgemarpa/blot-blob)** — Difference Image Analysis (DIA) scene modeling for crowded fields.
- **[`roman-lcs`](https://github.com/jorgemarpa/roman-lcs)** — Vectorized PRF, aperture (`AP_SNR`, `AP_3PIX`), and `data + dumo` light-curve extraction.

---

## Pipeline Workflow

![TRExS Roman WFI Light Curve Extraction Workflow](lightcurve_extraction_workflow.png)

1. **L2 Product Precomputation** (`precompute_products_l2.py`) — Caches per-detector MAST L2 product lists (`l2_prodlists/`) with `execution_plan` and `s3_uri`.
2. **Target & Batch Generation** (`generate_target_list.py`) — Filters catalogs (`MATCHUP.MASTER.XYM`, CSV, Parquet, or MAST L4) to the active detector footprint and partitions targets into chunked batches.
3. **Global ePSF Library** (`build_epsf_library.sh`) — Builds per-detector `photutils` + `stpsf` ePSF models, per-CCD diagnostics, and an 18-detector WFI focal-plane mosaic.
4. **Parallel Light-Curve Extraction** (`run_batch_local.sh`, `run_pipeline_slurm.sh`, `run_pipeline_slurm_array.sh`) — Extracts PRF, aperture, DIA, and `data + dumo` light curves across multi-core workstations or SMDC Slurm arrays and packages `.tar.gz` archives.
5. **Summary Aggregation** (`process_lightcurve_summary.py`) — Streams FITS light curves (directly from `.tar.gz` archives or disk) into summary Parquet catalogs and pointing drift `.npz` files.

---

## Documentation

- **[How to Run on SMDC](howt_to_run_smdc.md)** — Step-by-step instructions for setting up the conda environment, preparing catalogs/batches, building ePSFs, running Slurm job arrays on `smdc-roman-east1`, and pushing archives to S3.
- **[Detailed CLI & Script Reference](CLI_REFERENCE.md)** — Complete CLI flags, configuration defaults, output schemas, and local/SMDC execution examples for every script.
- **[Notebooks](notebooks/)** — Interactive tutorials and science/diagnostic analysis notebooks (`build_ePSF.ipynb`, `demo_extract_photutils_epsf_lc.ipynb`, `compare_pid1055_catalogs.ipynb`, `compare_data_vs_dumo.ipynb`, `romcom_pid1055_lcs_analysis.ipynb`).

---

## Credits & References

- **Developer**: Jorge Martinez-Palomera (2026, TRExS Team)
- **TRExS Collaboration**: [TRExS — Transiting Exoplanet & Stellar Survey with Roman (2023AAS...24125702W)](https://scixplorer.org/abs/2023AAS...24125702W/abstract?fromADS=true&ads_compat=1)
