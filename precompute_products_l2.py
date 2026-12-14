#!/usr/bin/env python3
"""
Precompute MAST ``products_l2`` tables for a Roman program/filter across WFI detectors.

Saves one combined CSV (and optional Parquet) per detector under
``<pid_dir>/l2_prodlists/products_l2_pid<PID>_wfi<DD>_<filter>.csv``, keeping all
execution plans together so ``roman-lcs`` can filter by ``execution_plan`` on load
without querying MAST.
"""

from __future__ import annotations

import argparse
import logging
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
from astroquery.mast import MastMissions, Observations
from roman_cuts.com import query_mast_files
from roman_lcs.catalog import parse_asdf_filename
from roman_lcs.scripts.extract_lightcurve import resolve_pid_dir

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("precompute_products_l2")


def parse_detectors(detector_arg: str) -> List[int]:
    """Parse 'all', single detector ('2', 'WFI02'), comma list ('1,2'), or range ('1-4')."""
    if detector_arg.strip().lower() in ("all", "*"):
        return list(range(1, 19))
    dets: List[int] = []
    for part in detector_arg.split(","):
        tok = part.strip().upper()
        if not tok:
            continue
        if tok.startswith(("WFI", "SCA")):
            tok = tok[3:]
        if "-" in tok:
            a, b = tok.split("-", 1)
            dets.extend(range(int(a), int(b) + 1))
        else:
            dets.append(int(tok))
    out = sorted(set(dets))
    if any(d < 1 or d > 18 for d in out) or not out:
        raise ValueError(f"Invalid detector selection: {detector_arg!r}")
    return out


def fetch_and_save_detector_l2_table(
    *,
    pid: int,
    detector: int,
    filter_name: str,
    output_dir: Path,
    page_size: int = 50,
    write_parquet: bool = False,
    overwrite: bool = False,
) -> Dict[str, Any]:
    """Query paginated MAST L2 products for one detector (all execution plans) and save."""
    filt_low = filter_name.strip().lower()
    filt_up = filter_name.strip().upper()
    csv_path = output_dir / f"products_l2_pid{int(pid):05d}_wfi{detector:02d}_{filt_low}.csv"
    pq_path = csv_path.with_suffix(".parquet")

    if not overwrite and csv_path.is_file() and csv_path.stat().st_size > 0 and (not write_parquet or pq_path.is_file()):
        df_existing = pd.read_csv(csv_path)
        log.info("[WFI%02d] Already exists (%d rows): %s", detector, len(df_existing), csv_path)
        return {"detector": detector, "status": "skipped", "rows": len(df_existing), "csv": str(csv_path)}

    mission = MastMissions(mission="roman")
    res = query_mast_files(
        program_id=int(pid),
        detector=detector,
        filter_name=filt_up,
        file_type="l2",
        execution_plan=None,
        mission=mission,
        page_size=page_size,
    )
    products = res[0] if isinstance(res, tuple) else res
    df = products.to_pandas() if len(products) > 0 else pd.DataFrame(columns=["filename", "execution_plan"])

    if "filename" in df.columns and len(df) > 0:
        parsed = [parse_asdf_filename(str(fn)) for fn in df["filename"]]
        if "execution_plan" not in df.columns:
            df["execution_plan"] = [p.get("execution_plan") for p in parsed]
        if "observation" not in df.columns:
            df["observation"] = [p.get("observation") for p in parsed]
        if "pass" not in df.columns:
            df["pass"] = [p.get("pass_num") for p in parsed]
        if "s3_uri" not in df.columns:
            access_vals = (
                df["access"].astype(str).str.upper().tolist()
                if "access" in df.columns
                else ["PUBLIC"] * len(df)
            )
            df["s3_uri"] = [
                f"s3://stpubdata/roman/public/{int(pid)}/L2/{Path(str(fn)).name}"
                if acc == "PUBLIC"
                else ""
                for fn, acc in zip(df["filename"], access_vals)
            ]

    output_dir.mkdir(parents=True, exist_ok=True)
    df.to_csv(csv_path, index=False)
    if write_parquet:
        df.to_parquet(pq_path, index=False)

    log.info("[WFI%02d] Saved %d L2 products -> %s", detector, len(df), csv_path)
    return {"detector": detector, "status": "saved", "rows": len(df), "csv": str(csv_path)}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Precompute MAST products_l2 tables for Roman WFI detectors.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--pid", type=int, default=1055, help="Roman Program ID.")
    parser.add_argument("--filter", type=str, default="F146", help="Roman WFI filter.")
    parser.add_argument("--detector", type=str, default="all", help="Detector(s): 'all', '2', '1-4', '1,2'.")
    parser.add_argument("--data-dir", type=str, default=None, help="Base/PID data dir (defaults to resolve_pid_dir).")
    parser.add_argument("--output-dir", type=str, default=None, help="Output folder (defaults to <pid_dir>/l2_prodlists).")
    parser.add_argument("--page-size", type=int, default=50, help="MAST pagination chunk size.")
    parser.add_argument("--workers", "-j", type=int, default=2, help="Concurrent detector query threads.")
    parser.add_argument("--parquet", action="store_true", help="Also write .parquet alongside .csv.")
    parser.add_argument("--overwrite", action="store_true", help="Overwrite existing product list files.")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    detectors = parse_detectors(args.detector)
    pid_dir = Path(resolve_pid_dir(args.pid, data_dir=args.data_dir))
    out_dir = Path(args.output_dir) if args.output_dir else pid_dir / "l2_prodlists"

    Observations.enable_cloud_dataset()
    log.info("Precomputing products_l2 for PID=%d, filter=%s, detectors=%s -> %s", args.pid, args.filter.upper(), detectors, out_dir)

    results = []
    n_workers = max(1, min(int(args.workers), len(detectors)))
    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        futs = {
            pool.submit(
                fetch_and_save_detector_l2_table,
                pid=args.pid,
                detector=d,
                filter_name=args.filter,
                output_dir=out_dir,
                page_size=args.page_size,
                write_parquet=args.parquet,
                overwrite=args.overwrite,
            ): d
            for d in detectors
        }
        for fut in as_completed(futs):
            d = futs[fut]
            try:
                results.append(fut.result())
            except Exception as exc:
                log.exception("[WFI%02d] Failed: %s", d, exc)
                results.append({"detector": d, "status": "failed", "error": str(exc)})

    failed = [r for r in results if r["status"] == "failed"]
    log.info("Summary: %d/%d detectors succeeded.", len(results) - len(failed), len(results))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
