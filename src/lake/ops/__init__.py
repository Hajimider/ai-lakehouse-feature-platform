"""Operational analytics and offline business trade-off reporting."""

from lake.ops.business_tradeoffs import (
    benchmark_recompute_granularity,
    benchmark_storage_layouts,
    build_weekly_feature_availability_report,
    compute_gini,
    evaluate_pit_strictness_tradeoffs,
    render_feature_ops_weekly_markdown,
    resolve_snapshot_paths,
    run_business_tradeoffs_pipeline,
)

__all__ = [
    "benchmark_recompute_granularity",
    "benchmark_storage_layouts",
    "build_weekly_feature_availability_report",
    "compute_gini",
    "evaluate_pit_strictness_tradeoffs",
    "render_feature_ops_weekly_markdown",
    "resolve_snapshot_paths",
    "run_business_tradeoffs_pipeline",
]
