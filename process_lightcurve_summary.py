#!/usr/bin/env python3
"""
process_lightcurve_summary.py
=============================
Extract and aggregate summary metrics, photometry, flags, and dx/dy shifts
from Roman Commissioning light curves for a specified PID and SCA detector.

Saves summary parquet catalog and dx/dy time series npz into:
    trexs-pipeline/data/extraction/
Filenames:
    romcom_pid{pid:05d}_sca{sca:02d}_lcs_summary.parquet
    romcom_pid{pid:05d}_sca{sca:02d}_dx_dy_time.npz
"""

import argparse
import glob
import io
import os
import re
import sys
import tarfile
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from pathlib import Path

import fitsio
import numpy as np
import pandas as pd
from astropy.io import fits
from tqdm import tqdm

# Add repo to python path for utils
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_SRC = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "roman-lcs", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

from roman_lcs.catalog import find_catalog_path, load_catalog


def parse_args():
    parser = argparse.ArgumentParser(
        description="Aggregate Roman light curve metrics into summary parquet and dx/dy npz.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--pid",
        type=int,
        default=1055,
        help="Program ID (PID), e.g. 1055.",
    )
    parser.add_argument(
        "--sca",
        type=int,
        default=2,
        help="SCA / Detector integer (1-18), e.g. 2.",
    )
    parser.add_argument(
        "--smdc",
        action="store_true",
        help="Use SMDC paths (catalogs under /home/jimartin/romcom, archives/lightcurves under /data/jimartin/romcom).",
    )
    parser.add_argument(
        "--data-dir",
        type=str,
        default=None,
        help="Root input data directory containing pid subfolders (default: /Users/jimartin/Work/ROMAN/data/romcom, or /home/jimartin/romcom with --smdc).",
    )
    parser.add_argument(
        "--archives-dir",
        type=str,
        default=None,
        help="Directory containing *lightcurves.tar.gz archives (streamed in-memory without unpacking to disk).",
    )
    parser.add_argument(
        "--lc-dir",
        type=str,
        default=None,
        help="Root directory containing batch light curve subfolders. If None, resolves from data-dir, pid, and sca.",
    )
    parser.add_argument(
        "--catalog",
        type=str,
        default=None,
        help="Path to clean export catalog CSV. If None, resolves from data-dir, pid, and sca.",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=os.path.join(SCRIPT_DIR, "data", "extraction"),
        help="Directory to save summary parquet and dx/dy npz.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Number of parallel workers (default: 3 with --smdc to limit EFS contention, 16 locally).",
    )
    parser.add_argument(
        "--max-files",
        type=int,
        default=None,
        help="Optional limit on number of files to process.",
    )
    return parser.parse_args()


def _extract_row_from_header_and_data(h0, data, filename, batch_dir):
    """Extract summary metrics, flags, and drift arrays from an open FITS header and table."""
    flags = np.asarray(data["PSF_FIT_FLAG"])
    psf_flux = np.asarray(data["PSF_FLUX"])
    chi2 = np.asarray(data["PSF_CHI2"])
    psf_qual = np.asarray(data["PSF_QUALITY"])
    ap_snr_qual = np.asarray(data["AP_SNR_QUALITY"])

    dcol = np.asarray(data["PSF_DCOL"])
    drow = np.asarray(data["PSF_DROW"])

    n_frames = len(flags)

    # Flag statistics
    n_clean_fit = int(np.sum(flags == 0))
    n_not_converged = int(np.sum((flags & 1) > 0))
    n_max_iter = int(np.sum((flags & 2) > 0))
    n_linalg_failed = int(np.sum((flags & 4) > 0))
    n_non_finite_weights = int(np.sum((flags & 8) > 0))
    n_insufficient_pixels = int(np.sum((flags & 16) > 0))
    n_diverged_offset = int(np.sum((flags & 32) > 0))
    n_negative_flux = int(np.sum((flags & 64) > 0))
    n_high_chi2 = int(np.sum((flags & 128) > 0))

    # DQ statistics
    n_bad_dq_psf = int(np.sum(psf_qual != 0))
    n_bad_dq_ap = int(np.sum(ap_snr_qual != 0))

    # Precision metrics and median fluxes from header
    target_id = (
        h0.get("TARGETID")
        or h0.get("TARGNAME")
        or h0.get("OBJECT")
        or h0.get("TARGET_ID")
    )
    if not target_id:
        raise ValueError(f"Missing target identifier header keyword in {filename}")

    col_names = set(data.dtype.names or ())
    row_dict = {
        "filename": os.path.basename(filename),
        "batch_id": batch_dir,
        "target_id": str(target_id),
        "mission": str(h0.get("MISSION", "Roman")),
        "instrument": str(h0.get("INSTRUME", "WFI")),
        "exec_plan": h0.get("EXECPLAN", np.nan),
        "sca": h0.get("SCA", np.nan),
        "filter": str(h0.get("FILTER", "")),
        "catfile": str(h0.get("CATFILE", "")),
        "ra": float(h0.get("RA_OBJ", np.nan)),
        "dec": float(h0.get("DEC_OBJ", np.nan)),
        "ntimes": int(h0.get("NTIMES", n_frames)),
        # Precision metrics (header cards) & median fluxes
        "cdpp_psf": float(h0.get("CDPP_PSF", np.nan)),
        "rms_psf": float(h0.get("RMS_PSF", np.nan)),
        "p2p_psf": float(h0.get("P2P_PSF", np.nan)),
        "mad_psf": float(h0.get("MAD_PSF", np.nan)),
        "med_psf_flux": float(h0.get("MED_FLUX", np.nan)),
        "med_snr_flux": float(h0.get("MED_SNR", np.nan)),
        "med_iso_flux": float(h0.get("MED_ISO", np.nan)),
        "med_3pix_flux": float(h0.get("MED_3PX", np.nan)),
        # Median crowding
        "med_crowdsap_snr": float(
            np.nanmedian(data["AP_SNR_CROWDSAP"]) if "AP_SNR_CROWDSAP" in col_names else np.nan
        ),
        "med_crowdsap_iso": float(
            np.nanmedian(data["AP_ISO_CROWDSAP"]) if "AP_ISO_CROWDSAP" in col_names else np.nan
        ),
        "med_crowdsap_3pix": float(
            np.nanmedian(data["AP_3PIX_CROWDSAP"]) if "AP_3PIX_CROWDSAP" in col_names else np.nan
        ),
        # Median flux fraction (FLFRCSAP)
        "med_flfrcsap_snr": float(
            np.nanmedian(data["AP_SNR_FLFRCSAP"]) if "AP_SNR_FLFRCSAP" in col_names else np.nan
        ),
        "med_flfrcsap_iso": float(
            np.nanmedian(data["AP_ISO_FLFRCSAP"]) if "AP_ISO_FLFRCSAP" in col_names else np.nan
        ),
        "med_flfrcsap_3pix": float(
            np.nanmedian(data["AP_3PIX_FLFRCSAP"]) if "AP_3PIX_FLFRCSAP" in col_names else np.nan
        ),
        # Median fit chi2
        "med_chi2_psf": float(np.nanmedian(chi2)),
        # Flag breakdown
        "n_frames": n_frames,
        "n_clean_fit": n_clean_fit,
        "n_not_converged": n_not_converged,
        "n_max_iter": n_max_iter,
        "n_linalg_failed": n_linalg_failed,
        "n_non_finite_weights": n_non_finite_weights,
        "n_insufficient_pixels": n_insufficient_pixels,
        "n_diverged_offset": n_diverged_offset,
        "n_negative_flux": n_negative_flux,
        "n_high_chi2": n_high_chi2,
        "n_bad_dq_psf": n_bad_dq_psf,
        "n_bad_dq_ap": n_bad_dq_ap,
    }

    # Populate precision metrics & median fluxes across all photometry methods (standard, DIA, dumo)
    method_specs = [
        ("psf", ("PSF",), "PSF_FLUX", True),
        ("psf_dia", ("PSD",), "PSF_DIA_FLUX", True),
        ("dumo_psf", ("DPF",), "DUMO_PSF_FLUX", False),
        ("dumo_psf_dia", ("DPD",), "DUMO_PSF_DIA_FLUX", False),
        ("snr", ("SNR",), "AP_SNR_FLUX", False),
        ("snr_dia", ("SND",), "AP_SNR_DIA_FLUX", False),
        ("dumo_snr", ("DSN",), "DUMO_AP_SNR_FLUX", False),
        ("dumo_snr_dia", ("DSD",), "DUMO_AP_SNR_DIA_FLUX", False),
        ("3pix", ("3P", "3PX"), "AP_3PIX_FLUX", False),
        ("3pix_dia", ("3D",), "AP_3PIX_DIA_FLUX", False),
        ("dumo_3pix", ("D3P",), "DUMO_AP_3PIX_FLUX", False),
        ("dumo_3pix_dia", ("D3D",), "DUMO_AP_3PIX_DIA_FLUX", False),
        ("iso", ("ISO",), "AP_ISO_FLUX", False),
    ]

    for key, hdr_tags, flux_col, use_clean_flag in method_specs:
        for met in ("cdpp", "rms", "p2p", "mad"):
            val = np.nan
            for tag in hdr_tags:
                hkey = f"{met.upper()}_{tag}"
                if hkey in h0:
                    val = float(h0.get(hkey, np.nan))
                    break
            row_dict[f"{met}_{key}"] = val

        med_key = f"med_{key}_flux"
        if med_key not in row_dict:
            row_dict[med_key] = np.nan

        if flux_col in col_names:
            f_arr = np.asarray(data[flux_col], dtype=float)
            f_clean = f_arr[flags == 0] if (use_clean_flag and np.any(flags == 0)) else f_arr
            if np.isnan(row_dict[med_key]):
                row_dict[med_key] = float(np.nanmedian(f_clean)) if len(f_clean) > 0 else float(np.nanmedian(f_arr))
            med_val = row_dict[med_key]
            if np.isnan(row_dict[f"rms_{key}"]) and len(f_clean) > 10 and np.isfinite(med_val) and med_val > 0:
                finite_f = f_clean[np.isfinite(f_clean)]
                if len(finite_f) > 10:
                    row_dict[f"rms_{key}"] = float(np.nanstd(finite_f) / med_val) * 1e6
                    row_dict[f"mad_{key}"] = (
                        float(np.nanmedian(np.abs(finite_f - np.nanmedian(finite_f))) * 1.4826 / med_val) * 1e6
                    )
                    diff = np.diff(finite_f)
                    row_dict[f"p2p_{key}"] = (
                        float(np.nanmedian(np.abs(diff)) * 1.4826 / (np.sqrt(2) * med_val)) * 1e6
                    )
                    row_dict[f"cdpp_{key}"] = row_dict[f"p2p_{key}"]

    return row_dict, dcol, drow


def process_file(f):
    try:
        h0 = fitsio.read_header(f, ext=0)
        data = fitsio.read(f, ext=1)
        batch_dir = os.path.basename(os.path.dirname(f))
        return _extract_row_from_header_and_data(h0, data, f, batch_dir)
    except Exception as e:
        print(f"Error processing {f}: {e}")
        return None, None, None


def _batch_id_from_archive_name(archive_path):
    m = re.search(r"((?:near_border_)?batch\d+)", os.path.basename(archive_path))
    return m.group(1) if m else os.path.splitext(os.path.basename(archive_path))[0]


def process_archive(archive_path, extract_time_cadence=False):
    """Stream all *_lc.fits members inside a .tar.gz/.tar archive in memory without writing to disk."""
    results = []
    time_arr = None
    cadence_arr = None
    batch_id = _batch_id_from_archive_name(archive_path)
    legacy_coord_re = re.compile(r"_ra-?\d+\.\d+_dec[+-]?\d+\.\d+_lc\.fits$")

    try:
        buf_bytes = 4 * 1024 * 1024
        with open(archive_path, "rb", buffering=buf_bytes) as arch_fh:
            with tarfile.open(fileobj=arch_fh, mode="r|*", bufsize=buf_bytes) as tf:
                for member in tf:
                    if not member.isfile():
                        continue
                    name = os.path.basename(member.name)
                    if name.startswith("._") or not name.endswith("_lc.fits") or legacy_coord_re.search(name):
                        continue
                    fobj = tf.extractfile(member)
                    if fobj is None:
                        continue
                    raw = fobj.read()
                    try:
                        with fits.open(io.BytesIO(raw), memmap=False) as hdul:
                            h0 = hdul[0].header
                            data = hdul[1].data
                            if extract_time_cadence and time_arr is None and "TIME" in data.dtype.names:
                                time_arr = np.asarray(data["TIME"]).copy()
                                cadence_arr = np.asarray(data["CADENCENO"]).copy()
                            row, dcol, drow = _extract_row_from_header_and_data(h0, data, name, batch_id)
                            results.append((row, dcol, drow))
                    except Exception as e:
                        print(f"Error parsing {name} in {os.path.basename(archive_path)}: {e}")
    except Exception as e:
        print(f"Error reading archive {archive_path}: {e}")

    return archive_path, results, time_arr, cadence_arr


def main():
    args = parse_args()

    pid_5 = f"{args.pid:05d}"
    sca_2 = f"{args.sca:02d}"

    if args.workers is None:
        args.workers = 3 if args.smdc else 16

    if args.data_dir is None:
        args.data_dir = "/home/jimartin/romcom" if args.smdc else "/Users/jimartin/Work/ROMAN/data/romcom"
    output_base_dir = "/data/jimartin/romcom" if args.smdc else args.data_dir

    out_dir = os.path.abspath(args.output_dir)
    os.makedirs(out_dir, exist_ok=True)
    out_parquet = os.path.join(out_dir, f"romcom_pid{pid_5}_sca{sca_2}_lcs_summary.parquet")
    out_npz = os.path.join(out_dir, f"romcom_pid{pid_5}_sca{sca_2}_dx_dy_time.npz")

    # Resolve archives directory (if provided or in SMDC)
    archives_dir = os.path.abspath(args.archives_dir) if args.archives_dir else None
    if archives_dir is None and args.smdc:
        cand_arch = [
            os.path.join(output_base_dir, f"pid{pid_5}", "archives", f"sca{sca_2}"),
            os.path.join(output_base_dir, f"pid{pid_5}", "archives"),
        ]
        archives_dir = next((d for d in cand_arch if os.path.isdir(d)), cand_arch[0])

    # Resolve light curves directory (loose FITS fallback or explicit --lc-dir)
    if args.lc_dir:
        lc_dir = os.path.abspath(args.lc_dir)
    else:
        cand_dirs = [
            os.path.join(output_base_dir, f"pid{pid_5}", "lightcurves", f"sca{sca_2}"),
            os.path.join(output_base_dir, f"pid{args.pid}", "lightcurves", f"sca{sca_2}"),
            os.path.join(output_base_dir, f"pid{pid_5}", "lightcurves"),
            os.path.join(output_base_dir, f"pid{args.pid}", "lightcurves"),
        ]
        lc_dir = next((d for d in cand_dirs if os.path.isdir(d)), cand_dirs[0])

    # Resolve catalog file
    if args.catalog:
        catalog_path = os.path.abspath(args.catalog) if args.catalog.strip().lower() not in ("mast", "mast_l4") else args.catalog.strip().lower()
    else:
        try:
            catalog_path = find_catalog_path(pid=args.pid, detector=args.sca, data_dir=args.data_dir, file_format="xym")
        except FileNotFoundError:
            catalog_path = os.path.join(args.data_dir, f"pid{pid_5}", "catalogs", "MATCHUP.MASTER.XYM")

    print("========================================================================")
    print("Roman WFI Light Curve Metrics Aggregation")
    print("========================================================================")
    print(f"Program ID (PID)  : {args.pid} (pid{pid_5})")
    print(f"Detector (SCA)    : {args.sca} (sca{sca_2})")
    print(f"Light Curves Dir  : {lc_dir}")
    if archives_dir:
        print(f"Archives Dir      : {archives_dir}")
    print(f"Catalog File      : {catalog_path}")
    print(f"Output Directory  : {out_dir}")
    print(f"Summary Parquet   : {out_parquet}")
    print(f"Drift Time Series : {out_npz}")
    print("========================================================================")

    # Discover .tar.gz/.tar archives first (if --archives-dir or --smdc), else loose *_lc.fits
    archive_files = []
    if archives_dir and os.path.isdir(archives_dir):
        valid_arch_exts = (".tar.gz", ".tgz", ".tar")
        arch_pat = f"*pid{pid_5}*sca{sca_2}*lightcurves.tar*"
        archive_files = sorted(
            f
            for f in set(
                glob.glob(os.path.join(archives_dir, arch_pat))
                + glob.glob(os.path.join(archives_dir, "**", arch_pat), recursive=True)
            )
            if f.endswith(valid_arch_exts)
        )
        if not archive_files:
            archive_files = sorted(
                f
                for f in set(
                    glob.glob(os.path.join(archives_dir, "*lightcurves.tar*"))
                    + glob.glob(os.path.join(archives_dir, "**", "*lightcurves.tar*"), recursive=True)
                )
                if f.endswith(valid_arch_exts)
            )
        if args.max_files and args.max_files > 0:
            archive_files = archive_files[: args.max_files]

    files = []
    if not archive_files:
        lc_pattern = f"trexs_roman_wfi_pid{args.pid}_wfi{sca_2}_*_lc.fits"
        legacy_coord_re = re.compile(r"_ra-?\d+\.\d+_dec[+-]?\d+\.\d+_lc\.fits$")
        print(f"Finding light curve files matching {lc_pattern} in {lc_dir}...")
        t0 = time.time()
        files = sorted(
            f
            for f in set(
                glob.glob(os.path.join(lc_dir, lc_pattern))
                + glob.glob(os.path.join(lc_dir, "**", lc_pattern), recursive=True)
            )
            if not legacy_coord_re.search(os.path.basename(f))
        )
        if args.max_files and args.max_files > 0:
            files = files[: args.max_files]
        print(f"Found {len(files):,} files in {time.time() - t0:.2f}s")
    else:
        print(f"Found {len(archive_files):,} light curve archives in {archives_dir} (streaming in-memory)")

    if not archive_files and not files:
        print(f"No archives or FITS files found (archives_dir={archives_dir}, lc_dir={lc_dir}). Exiting.")
        sys.exit(1)

    # Load and prepare standardized catalog
    print(f"Loading catalog from {catalog_path}...")
    t0 = time.time()
    phot_dict = {
        "conversion_megajanskys": 0.20976276695728302,
        "conversion_megajanskys_uncertainty": 0.010282833129167557,
        "pixel_area": 2.7199976212338717e-13,
    }
    cat = load_catalog(
        source=catalog_path,
        pid=args.pid,
        detector=args.sca,
        data_dir=args.data_dir,
        phot_meta=phot_dict,
        keep_extra=True,
    )
    cat = cat.dropna(subset=["source_id"]).drop_duplicates(subset=["source_id"]).copy()
    cat["roman_source_id"] = cat["source_id"]
    if "f146_ab_mag" in cat.columns:
        cat["f146_mag"] = cat["f146_ab_mag"]
    elif "f146_inst_mag" in cat.columns:
        cat["f146_mag"] = cat["f146_inst_mag"]
    if "f146_ab_mag_err" in cat.columns:
        cat["f146_mag_err"] = cat["f146_ab_mag_err"]
    elif "f146_inst_mag_err" in cat.columns:
        cat["f146_mag_err"] = cat["f146_inst_mag_err"]
    if "f146_flux" in cat.columns:
        cat["cat_flux_dn_s"] = cat["f146_flux"]
    else:
        cat["cat_flux_dn_s"] = np.nan
    cat["match_id"] = cat["source_id"].astype(str).str.replace("_", " ").str.strip()
    print(f"Catalog indexed with {len(cat):,} entries in {time.time() - t0:.2f}s")

    rows = []
    all_dcol = []
    all_drow = []
    t_start = time.time()

    if archive_files:
        print(f"Streaming {len(archive_files):,} archives in parallel with {args.workers} process workers...")
        all_t_arrs: list = []  # (t_arr, cadence_arr) from every archive
        with ProcessPoolExecutor(max_workers=args.workers) as executor:
            futures = [
                executor.submit(process_archive, arch, True)
                for arch in archive_files
            ]
            pbar = tqdm(as_completed(futures), total=len(futures), desc="Streaming archives", unit="archive")
            for fut in pbar:
                arch_path, arch_results, t_arr, c_arr = fut.result()
                if t_arr is not None:
                    all_t_arrs.append((t_arr, c_arr))
                for row, dcol, drow in arch_results:
                    if row is not None:
                        rows.append(row)
                        if dcol is not None:
                            all_dcol.append(dcol)
                            all_drow.append(drow)
                pbar.set_postfix(lcs=f"{len(rows):,}")
        # Pick the time_array whose length is the most common across all archives.
        # This discards stub archives (e.g. partial runs with far fewer epochs).
        from collections import Counter as _Counter
        t_len_counts = _Counter(len(t) for t, _ in all_t_arrs)
        modal_t_len = t_len_counts.most_common(1)[0][0] if t_len_counts else 0
        modal_t_pair = next(((t, c) for t, c in all_t_arrs if len(t) == modal_t_len), (None, None))
        time_array, cadence_array = modal_t_pair
        if modal_t_len:
            print(f"  Modal epoch count: {modal_t_len} frames "
                  f"({t_len_counts[modal_t_len]}/{len(all_t_arrs)} archives); "
                  f"other lengths: { {k: v for k, v in t_len_counts.items() if k != modal_t_len} or 'none' }")
    else:
        # Read sample file to get time array
        sample_f = files[0]
        time_array = fitsio.read(sample_f, ext=1, columns=["TIME"])["TIME"]
        cadence_array = fitsio.read(sample_f, ext=1, columns=["CADENCENO"])["CADENCENO"]

        print(f"Processing {len(files):,} light curves in parallel with {args.workers} workers...")
        with ThreadPoolExecutor(max_workers=args.workers) as executor:
            for row, dcol, drow in tqdm(
                executor.map(process_file, files),
                total=len(files),
                desc="Processing light curves",
                unit="file",
            ):
                if row is not None:
                    rows.append(row)
                    if dcol is not None and len(dcol) == len(time_array):
                        all_dcol.append(dcol)
                        all_drow.append(drow)

    print(f"Finished parsing {len(rows):,} files in {time.time() - t_start:.2f}s.")
    if not rows:
        print("No valid light curve rows were parsed. Exiting.")
        sys.exit(1)

    # Assemble DataFrame and merge with catalog
    df = pd.DataFrame(rows)
    print(f"Merging with catalog ({len(df):,} lightcurves)...")
    df["match_id"] = df["target_id"].astype(str).str.replace("_", " ").str.strip()
    merge_cols = [
        c
        for c in (
            "match_id",
            "roman_source_id",
            "f146_mag",
            "f146_mag_err",
            "cat_flux_dn_s",
            "clean",
            "gaia_g",
            "gaia_bp",
            "gaia_rp",
        )
        if c in cat.columns
    ]
    merged_df = df.merge(
        cat[merge_cols],
        on="match_id",
        how="left",
    )
    merged_df.drop(columns=["match_id"], inplace=True)

    # Save to Parquet
    print(f"Saving summary DataFrame to {out_parquet}...")
    merged_df.to_parquet(out_parquet, index=False)
    print("Saved Parquet successfully.")

    # Compute median dx and dy across all targets as a function of time
    print("Computing time-series dx/dy drift...")
    if all_dcol and all_drow:
        from collections import Counter

        len_counts = Counter(len(x) for x in all_dcol)
        if time_array is not None and len_counts.get(len(time_array), 0) > 0:
            target_len = len(time_array)
        else:
            target_len = len_counts.most_common(1)[0][0]

        paired = [
            (dc, dr)
            for dc, dr in zip(all_dcol, all_drow)
            if len(dc) == target_len and len(dr) == target_len
        ]
        if len(paired) < len(all_dcol):
            print(
                f"  Filtered {len(all_dcol) - len(paired):,} drift arrays with length != {target_len} "
                f"(retaining {len(paired):,})."
            )
        all_dcol = np.array([p[0] for p in paired], dtype=np.float32)
        all_drow = np.array([p[1] for p in paired], dtype=np.float32)

        median_dx = np.nanmedian(all_dcol, axis=0)
        p16_dx = np.nanpercentile(all_dcol, 16, axis=0)
        p84_dx = np.nanpercentile(all_dcol, 84, axis=0)

        median_dy = np.nanmedian(all_drow, axis=0)
        p16_dy = np.nanpercentile(all_drow, 16, axis=0)
        p84_dy = np.nanpercentile(all_drow, 84, axis=0)

        print(f"Saving dx/dy time series to {out_npz}...")
        np.savez_compressed(
            out_npz,
            time=time_array,
            cadence=cadence_array,
            median_dx=median_dx,
            p16_dx=p16_dx,
            p84_dx=p84_dx,
            median_dy=median_dy,
            p16_dy=p16_dy,
            p84_dy=p84_dy,
            n_targets=len(all_dcol),
        )
        print("Saved dx/dy time series successfully.")

    print("All extraction artifacts generated successfully!")
    print(f"  Parquet: {out_parquet}")
    print(f"  NPZ:     {out_npz}")


if __name__ == "__main__":
    main()
