#!/usr/bin/env python
"""
generate_target_list.py
=======================
Target list generator and batch partitioner for Roman WFI light curve extraction.

Features:
- Minimal overhead: Loads the catalog and reference ASDF WCS exactly once.
- Safe detector boundary filtering: Excludes edge margin (< 25 pixels).
- Adaptive cutout sizes: e.g. 25 px for faint stars, 31 px for bright stars (< 18.0 mag).
- Diagnostic plotting flag: Probabilistic (Bernoulli trial, e.g. p=0.001) or fixed sample count (e.g. 100).
- Dual Output Modes:
  1. Full target list (default): Single text file containing all targets (for run_pipeline.sh or Slurm arrays).
  2. Batch mode (--batch): Partitions targets sequentially into chunks of N stars per file
     (e.g. --batch-size 1000) for batch processing with run_batch_local.sh.
"""

import argparse
import logging
import os
import sys
from pathlib import Path
from typing import List, Optional

import asdf
import astropy.units as u
import numpy as np
import pandas as pd
from astropy.coordinates import SkyCoord

# Add repo to sys.path to access roman_lcs helpers if needed
REPOS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
ROMAN_LCS_SRC = os.path.join(REPOS_DIR, "roman-lcs", "src")
if ROMAN_LCS_SRC not in sys.path:
    sys.path.insert(0, ROMAN_LCS_SRC)

from roman_cuts.com.io import _get_default_mission, _open_asdf
from roman_lcs.catalog import load_catalog
from roman_lcs.scripts.extract_lightcurve import find_l2_files
from roman_lcs.utils import convert_abmag_to_l2_flux

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("generate_target_list")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate target lists or chunked batches from a Roman source catalog.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    # Core observation parameters
    parser.add_argument("--pid", type=str, default="1055", help="Program ID (PID).")
    parser.add_argument("--sca", type=int, default=2, help="SCA / Detector integer (1-18).")
    parser.add_argument("--filter", type=str, default="F146", help="Filter name.")
    parser.add_argument("--execution-plan", type=int, default=1, help="Roman execution plan number (default: 1).")
    parser.add_argument(
        "--data-dir",
        type=str,
        default="/Users/jimartin/Work/ROMAN/data/romcom",
        help="Root data directory containing pid<PID>/ structure.",
    )
    parser.add_argument(
        "--catalog",
        type=str,
        default=None,
        help="Path or filename of local catalog (CSV, XYM, or Parquet). Defaults to MATCHUP.MASTER.XYM (local XYM catalog).",
    )
    parser.add_argument(
        "--catalog-type",
        type=str,
        choices=["csv", "xym", "parquet", "l4"],
        default=None,
        help="Catalog type to auto-discover when --catalog is omitted (default: xym).",
    )
    parser.add_argument(
        "--l4",
        action="store_true",
        default=False,
        help="Fetch and use the MAST L4 catalog matching the reference exposure instead of a local file.",
    )

    # Output mode & destinations
    parser.add_argument(
        "--batch",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Enable batch chunking into files of N targets.",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=str,
        default=None,
        help="Output target text file (full mode). Default: trexs-pipe/targets_pid{pid:05d}_sca{sca:02d}.txt.",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=None,
        help="Directory to save batch files (batch mode). Default: trexs-pipe/batches/.",
    )

    # Batch chunking options
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Target count per batch file (N).",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Maximum number of batches to export (batch mode).",
    )

    # Cutout dimensions & safe area
    parser.add_argument(
        "--safe-margin",
        "--edge-buffer",
        dest="safe_margin",
        type=int,
        default=25,
        help="Safe area margin in pixels from detector boundaries (0 to disable).",
    )
    parser.add_argument(
        "--border-only",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Filter for targets near the detector border (0 <= x,y < det_shape, but margin < safe_margin).",
    )
    parser.add_argument(
        "--keyword",
        type=str,
        default=None,
        help="Keyword to include in output filenames (e.g. 'near_border' or 'border').",
    )
    parser.add_argument(
        "--cutout-size",
        type=str,
        default="flexible",
        help=(
            "Cutout size in pixels: 'flexible' (adaptive by brightness: "
            "<18.5 mag -> 45px, 18.5-20.5 mag -> 35px, >=20.5 mag -> 25px) "
            "or a fixed integer applied to all targets (e.g. 25, 35, 45)."
        ),
    )

    # Diagnostic plotting flag selection
    parser.add_argument(
        "--n-plots",
        type=int,
        default=None,
        help="Exact number of random diagnostic stars to select (defaults to 100 in full mode if --plot-prob omitted).",
    )
    parser.add_argument(
        "--plot-prob",
        type=float,
        default=None,
        help="Bernoulli probability for diagnostic plotting (defaults to 0.001 in batch mode, ~1 in 1000).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible plot and target selection.",
    )
    parser.add_argument(
        "--mag-min",
        type=float,
        default=None,
        help="Minimum AB magnitude filter (inclusive).",
    )
    parser.add_argument(
        "--mag-max",
        type=float,
        default=None,
        help="Maximum AB magnitude filter (inclusive).",
    )
    parser.add_argument(
        "--random-sample",
        action="store_true",
        help="Randomly shuffle filtered targets using --seed before applying --max-targets or batching.",
    )
    parser.add_argument(
        "--max-targets",
        type=int,
        default=None,
        help="Limit total number of targets to export (useful for quick testing).",
    )
    return parser.parse_args()


def partition_into_batches(
    n_targets: int,
    batch_size: int = 1000,
    max_batches: Optional[int] = None,
) -> List[np.ndarray]:
    """
    Partition target indices sequentially into batches of size N.

    Parameters
    ----------
    n_targets : int
        Total number of candidate targets.
    batch_size : int
        Maximum number of targets per batch (N).
    max_batches : int, optional
        Maximum number of batches to create.

    Returns
    -------
    batches : List[np.ndarray]
        List of 1D arrays of target indices, one per batch.
    """
    batches = []
    for start_idx in range(0, n_targets, batch_size):
        if max_batches is not None and len(batches) >= max_batches:
            break
        end_idx = min(start_idx + batch_size, n_targets)
        batches.append(np.arange(start_idx, end_idx, dtype=int))
    return batches


def _resolve_mast_token(data_dir: str) -> Optional[str]:
    """Load MAST_API_TOKEN from environment or standard token files if present."""
    token = os.environ.get("MAST_API_TOKEN")
    if token:
        return token
    for cand in (
        os.path.join(data_dir, ".mast_token.txt"),
        os.path.expanduser("~/.mast_token"),
    ):
        if os.path.isfile(cand):
            try:
                from dotenv import dotenv_values
                vals = dotenv_values(cand)
                if vals.get("MAST_API_TOKEN"):
                    return str(vals["MAST_API_TOKEN"]).strip()
            except Exception:
                pass
            with open(cand, "r") as fh:
                raw = fh.read().strip()
                if raw.startswith("MAST_API_TOKEN="):
                    return raw.split("=", 1)[1].strip().strip("\"'")
                if raw and "=" not in raw:
                    return raw
    return None


def main() -> None:
    args = parse_args()
    clean_pid = str(int(args.pid)) if args.pid.isdigit() else args.pid
    filter_upper = args.filter.upper()
    data_dir = os.path.abspath(args.data_dir)

    if args.l4 and args.catalog is not None:
        raise ValueError("Cannot combine --l4 with --catalog; specify either a local file path or --l4.")

    # 1. Get Reference Image WCS and Photometry First (also enables MAST L4 lookup & flux thresholds)
    l2_files = find_l2_files(
        pid=int(clean_pid),
        detector_int=args.sca,
        filter_name=filter_upper,
        data_dir=data_dir,
        max_files=1,
        execution_plan=args.execution_plan,
    )
    if not l2_files:
        raise FileNotFoundError(f"Cannot find reference L2 exposure for PID {clean_pid}, SCA {args.sca:02d}.")

    ref_l2 = l2_files[0]
    ref_is_remote_mast = not os.path.isfile(ref_l2) and not str(ref_l2).startswith("s3://")
    mission_obj = _get_default_mission() if ref_is_remote_mast else None
    with _open_asdf(ref_l2, mission=mission_obj) as af:
        wcs = af["roman"]["meta"]["wcs"]
        det_shape = af["roman"]["data"].shape
        phot_meta = dict(af["roman"]["meta"].get("photometry", {}))

    # 2. Resolve & Load Standardized Catalog (XYM default, CSV, Parquet, or MAST L4)
    cat_source: Optional[str] = None
    cat_format: Optional[str] = args.catalog_type
    mast_token: Optional[str] = None

    if args.l4 or cat_format == "l4":
        cat_source = "mast_l4"
        cat_format = "mast_l4"
        mast_token = _resolve_mast_token(data_dir)
        log.info(f"Querying MAST L4 catalog matching {os.path.basename(l2_files[0])}...")
    elif args.catalog:
        if os.path.isabs(args.catalog) or os.path.exists(args.catalog):
            cat_source = os.path.abspath(args.catalog)
        else:
            cand_paths = [
                os.path.join(data_dir, f"pid{int(clean_pid):05d}", "catalogs", args.catalog),
                os.path.join(data_dir, f"pid{clean_pid}", "catalogs", args.catalog),
            ]
            cat_source = next((p for p in cand_paths if os.path.isfile(p)), cand_paths[0])
        log.info(f"Loading specified local catalog: {cat_source}")
    else:
        cat_format = cat_format or "xym"
        log.info(f"Searching {cat_format.upper()} catalog for PID {clean_pid}, SCA {args.sca} under {data_dir}...")

    cat_df = load_catalog(
        source=cat_source,
        pid=int(clean_pid),
        detector=args.sca,
        filter_name=filter_upper,
        data_dir=data_dir,
        l2_files=l2_files,
        format=cat_format,
        phot_meta=phot_meta,
        mast_token=mast_token,
        mast_fallback=False,
    )
    catalog_path = str(cat_df.attrs.get("catalog_path", cat_source or ""))
    log.info(
        f"Loaded {len(cat_df):,} sources from {catalog_path} "
        f"(format={cat_df.attrs.get('catalog_format')})"
    )

    x_det, y_det = wcs.backward_transform(cat_df["ra"].values, cat_df["dec"].values)
    margin = max(0, int(args.safe_margin))

    if args.border_only:
        # Near-border targets: on the active detector (0 <= x,y < det_shape), but within margin of any edge
        in_detector_strict = (
            (x_det >= 0)
            & (x_det < det_shape[1])
            & (y_det >= 0)
            & (y_det < det_shape[0])
        )
        in_safe_area = (
            (x_det >= margin)
            & (x_det < det_shape[1] - margin)
            & (y_det >= margin)
            & (y_det < det_shape[0] - margin)
        )
        is_border = in_detector_strict & ~in_safe_area
        log.info(
            f"Filtering for near-border targets (edge distance < {margin} px, 0 <= x,y < 4088). "
            f"Found {int(np.sum(is_border)):,} candidate edge stars."
        )
        cat_df = cat_df[is_border].copy().reset_index(drop=True)
    else:
        in_detector = (
            (x_det >= margin)
            & (x_det < det_shape[1] - margin)
            & (y_det >= margin)
            & (y_det < det_shape[0] - margin)
        )
        n_outside = int(np.sum(~in_detector))
        if n_outside > 0:
            log.info(
                f"Filtered {n_outside:,} sources outside safe detector margin ({margin} px). "
                f"Retaining {int(np.sum(in_detector)):,} candidate stars."
            )
            cat_df = cat_df[in_detector].copy().reset_index(drop=True)

    # 3. Resolve magnitude column and apply optional AB magnitude range filter
    mag_col = f"{filter_upper.lower()}_ab_mag"
    if mag_col not in cat_df.columns and "f146_ab_mag" in cat_df.columns:
        mag_col = "f146_ab_mag"

    if args.mag_min is not None or args.mag_max is not None:
        if mag_col not in cat_df.columns:
            raise ValueError(
                f"Cannot apply magnitude filter: '{mag_col}' not found in catalog columns "
                f"({list(cat_df.columns)})."
            )
        mags = pd.to_numeric(cat_df[mag_col], errors="coerce").to_numpy()
        mag_mask = np.isfinite(mags)
        if args.mag_min is not None:
            mag_mask &= mags >= args.mag_min
        if args.mag_max is not None:
            mag_mask &= mags <= args.mag_max
        n_before_mag = len(cat_df)
        cat_df = cat_df[mag_mask].copy().reset_index(drop=True)
        lo_str = f"{args.mag_min}" if args.mag_min is not None else "-inf"
        hi_str = f"{args.mag_max}" if args.mag_max is not None else "+inf"
        log.info(
            f"Filtered by {mag_col} in [{lo_str}, {hi_str}]: "
            f"retained {len(cat_df):,} / {n_before_mag:,} sources."
        )
        if len(cat_df) == 0:
            raise ValueError(f"No sources remain after filtering {mag_col} in [{lo_str}, {hi_str}].")

    if args.random_sample:
        log.info(f"Randomly shuffling {len(cat_df):,} candidate targets (seed={args.seed})...")
        cat_df = cat_df.sample(frac=1.0, random_state=args.seed).reset_index(drop=True)

    # 4. Resolve Target IDs from standardized catalog column
    target_ids = cat_df["source_id"].astype(str).str.replace(" ", "_").to_numpy()

    # 5. Determine Cutout Sizes ('flexible' adaptive by brightness, or fixed integer)
    cutout_arg = str(args.cutout_size).strip().lower()
    if cutout_arg == "flexible":
        bright_mag, bright_size = 18.5, 45
        mid_mag, mid_size = 20.5, 35
        default_size = 25

        flux_col = f"{filter_upper.lower()}_flux"
        if flux_col not in cat_df.columns and "f146_flux" in cat_df.columns:
            flux_col = "f146_flux"

        if mag_col in cat_df.columns:
            mags = pd.to_numeric(cat_df[mag_col], errors="coerce").to_numpy()
        elif flux_col in cat_df.columns:
            fluxes = pd.to_numeric(cat_df[flux_col], errors="coerce").to_numpy()
            f_bright = float(convert_abmag_to_l2_flux(bright_mag, meta=phot_meta))
            f_mid = float(convert_abmag_to_l2_flux(mid_mag, meta=phot_meta))
            mags = np.where(
                np.isfinite(fluxes) & (fluxes > f_bright),
                bright_mag - 1.0,
                np.where(
                    np.isfinite(fluxes) & (fluxes > f_mid),
                    0.5 * (bright_mag + mid_mag),
                    mid_mag + 1.0,
                ),
            )
        else:
            mags = None

        if mags is not None:
            is_bright = np.isfinite(mags) & (mags < bright_mag)
            is_mid = np.isfinite(mags) & (mags >= bright_mag) & (mags < mid_mag)
            cutout_sizes = np.where(
                is_bright,
                bright_size,
                np.where(is_mid, mid_size, default_size),
            )
            log.info(
                f"Flexible cutout sizes: {int(np.sum(is_bright)):,} targets @ {bright_size}px (<{bright_mag} mag), "
                f"{int(np.sum(is_mid)):,} @ {mid_size}px ({bright_mag}-{mid_mag} mag), "
                f"{int(len(mags) - np.sum(is_bright) - np.sum(is_mid)):,} @ {default_size}px."
            )
        else:
            cutout_sizes = np.full(len(cat_df), default_size, dtype=int)
            log.info(f"No magnitude/flux column found; using default {default_size}px cutout size.")
    else:
        try:
            fixed_size = int(cutout_arg)
        except ValueError as exc:
            raise ValueError(
                f"Invalid --cutout-size '{args.cutout_size}': expected 'flexible' or a positive integer."
            ) from exc
        if fixed_size <= 0:
            raise ValueError(f"Invalid --cutout-size {fixed_size}: must be a positive integer.")
        cutout_sizes = np.full(len(cat_df), fixed_size, dtype=int)
        log.info(f"Using fixed cutout size {fixed_size}px for all {len(cat_df):,} targets.")

    # 5. Handle Target Limit if requested
    n_total = len(cat_df)
    if args.max_targets is not None and args.max_targets > 0:
        n_export = min(args.max_targets, n_total)
        log.info(f"Limiting to first {n_export:,} targets (--max-targets).")
        cat_df = cat_df.iloc[:n_export].copy().reset_index(drop=True)
        target_ids = target_ids[:n_export]
        cutout_sizes = cutout_sizes[:n_export]
    else:
        n_export = n_total

    rng = np.random.default_rng(args.seed)

    # 6. Branch on Mode: Full List vs Batch Chunks
    if not args.batch:
        # --- Mode A: Full Single Target List ---
        if args.plot_prob is not None:
            plot_flags = (rng.uniform(0.0, 1.0, size=n_export) < args.plot_prob).astype(int)
        else:
            n_plots = args.n_plots if args.n_plots is not None else min(100, n_export)
            plot_flags = np.zeros(n_export, dtype=int)
            if n_plots > 0:
                plot_idx = rng.choice(n_export, size=min(n_plots, n_export), replace=False)
                plot_flags[plot_idx] = 1

        keyword_tag = args.keyword if args.keyword else ("near_border" if args.border_only else "")
        tag = f"_{keyword_tag}" if keyword_tag else ""

        output_file = (
            os.path.abspath(args.output)
            if args.output
            else os.path.join(
                os.path.dirname(os.path.abspath(__file__)),
                f"targets_pid{int(clean_pid):05d}_sca{args.sca:02d}{tag}.txt",
            )
        )
        os.makedirs(os.path.dirname(output_file), exist_ok=True)
        log.info(f"Writing full target list ({n_export:,} targets) to {output_file}...")

        ra_vals = cat_df["ra"].to_numpy(dtype=float)
        dec_vals = cat_df["dec"].to_numpy(dtype=float)
        with open(output_file, "w") as f:
            f.write("# ra dec cutout_size plot_flag target_id\n")
            for r, d, sz, plt_flg, tid in zip(ra_vals, dec_vals, cutout_sizes, plot_flags, target_ids):
                f.write(f"{r:.6f} {d:.6f} {sz} {plt_flg} {tid}\n")

        n_plots_sel = int(np.sum(plot_flags))
        log.info(f"Successfully generated target list with {n_export:,} targets ({n_plots_sel} plots).")

    else:
        # --- Mode B: Chunked Batches of N Targets ---
        keyword_tag = args.keyword if args.keyword else ("near_border" if args.border_only else "")
        tag = f"_{keyword_tag}" if keyword_tag else ""

        batches = partition_into_batches(
            n_targets=n_export,
            batch_size=args.batch_size,
            max_batches=args.max_batches,
        )
        log.info(
            f"Chunked {n_export:,} targets into {len(batches)} batches "
            f"({args.batch_size:,} targets per batch)..."
        )

        output_dir = (
            os.path.abspath(args.output_dir)
            if args.output_dir
            else os.path.join(os.path.dirname(os.path.abspath(__file__)), "batches")
        )
        os.makedirs(output_dir, exist_ok=True)

        prob = args.plot_prob if args.plot_prob is not None else 0.001
        total_exported = 0
        total_plots = 0

        for b_idx, idx_list in enumerate(batches):
            batch_num = b_idx + 1
            b_ras = cat_df["ra"].to_numpy(dtype=float)[idx_list]
            b_decs = cat_df["dec"].to_numpy(dtype=float)[idx_list]
            b_sizes = cutout_sizes[idx_list]
            b_ids = target_ids[idx_list]

            b_plots = (rng.uniform(0.0, 1.0, size=len(idx_list)) < prob).astype(int)
            batch_fname = f"targets_pid{int(clean_pid):05d}_sca{args.sca:02d}{tag}_batch{batch_num:04d}.txt"
            batch_path = os.path.join(output_dir, batch_fname)

            with open(batch_path, "w") as f:
                f.write("# ra dec cutout_size plot_flag target_id\n")
                for r, d, sz, plt_flg, tid in zip(b_ras, b_decs, b_sizes, b_plots, b_ids):
                    f.write(f"{r:.6f} {d:.6f} {sz} {plt_flg} {tid}\n")

            n_b = len(idx_list)
            n_plt = int(np.sum(b_plots))
            total_exported += n_b
            total_plots += n_plt
            log.info(f"Wrote Batch {batch_num:04d}: {n_b:,} targets ({n_plt} plots) -> {batch_path}")

        log.info(
            f"Completed: Exported {total_exported:,} targets across {len(batches)} batches "
            f"with {total_plots} diagnostic plots (~{prob*100:.2f}% probability) to {output_dir}."
        )


if __name__ == "__main__":
    main()
