#!/usr/bin/env python3
"""Generate offline business trade-off CSVs and weekly feature ops Markdown report."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from lake.config import load_settings
from lake.ops.business_tradeoffs import run_business_tradeoffs_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Compute reproducible storage/recompute/PIT trade-offs and offline weekly feature ops report."
    )
    parser.add_argument("--mode", choices=["full", "demo"], default="full")
    parser.add_argument("--snapshot", default=None, help="Optional explicit snapshot_id (defaults to latest.json)")
    parser.add_argument("--warehouse-dir", default=None, help="Optional warehouse directory override")
    parser.add_argument("--artifacts-dir", default=None, help="Optional artifacts output directory override")
    parser.add_argument("--reports-dir", default=None, help="Optional reports output directory override")
    parser.add_argument("--repeat", type=int, default=3, help="Number of timed scan repetitions per storage layout")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = load_settings(
        warehouse_dir=Path(args.warehouse_dir) if args.warehouse_dir else None,
        artifacts_dir=Path(args.artifacts_dir) if args.artifacts_dir else None,
    )
    reports_dir = Path(args.reports_dir).resolve() if args.reports_dir else (settings.project_root / "reports")

    result = run_business_tradeoffs_pipeline(
        warehouse_dir=settings.warehouse_dir,
        artifacts_dir=settings.artifacts_dir,
        reports_dir=reports_dir,
        mode=args.mode,
        snapshot_id=args.snapshot,
        benchmark_repeat=args.repeat,
    )
    summary = {
        "snapshot_id": result["snapshot_id"],
        "mode": result["mode"],
        "tradeoff_row_count": len(result["tradeoff_rows"]),
        "weekly_row_count": len(result["weekly_rows"]),
        "outputs": result["outputs"],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
