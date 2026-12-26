"""Strict recursive whitelist sanitization and atomic export for artifacts/portal_snapshot.json."""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path
from typing import Any

from lake.contracts import PORTAL_SCHEMA_VERSION, PORTAL_TOP_LEVEL_KEYS, UTC
from lake.storage.versioning import atomic_write_json
from lake.time_utils import format_utc_iso

ALLOWED_LAYER_KEYS = frozenset({"bronze", "silver", "quarantine", "gold", "offline"})
ALLOWED_LAYER_METRIC_KEYS = frozenset(
    {"row_count", "file_count", "total_bytes", "mean_bytes", "gini", "top10_share"}
)
ALLOWED_DQ_KEYS = frozenset(
    {
        "rule_version",
        "passed",
        "passed_count",
        "total_rules",
        "failed_rules",
        "quarantine_rows",
        "rollback_status",
        "fault_injection_verified",
        "zero_contamination",
        "rules",
    }
)
ALLOWED_DQ_RULE_KEYS = frozenset(
    {"rule_id", "passed", "status", "measured_value", "threshold", "comparator"}
)
ALLOWED_PARITY_KEYS = frozenset(
    {
        "passed",
        "zero_drift",
        "coverage",
        "expected_grid_size",
        "matched_keys",
        "missing_keys",
        "extra_keys",
        "total_diff_cells",
        "global_max_abs_err",
    }
)
ALLOWED_BENCHMARK_KEYS = frozenset(
    {
        "sample_size",
        "concurrency",
        "warmup",
        "p50_ms",
        "p95_ms",
        "p99_ms",
        "cold_start_ms",
        "throughput_rps",
        "error_rate",
        "passed",
    }
)

_FORBIDDEN_VALUE_PATTERNS = (
    re.compile(r"[A-Za-z]:[\\/]"),
    re.compile(r"postgresql(\+\w+)?://", re.IGNORECASE),
    re.compile(r"postgres://", re.IGNORECASE),
    re.compile(r"password\s*=", re.IGNORECASE),
    re.compile(r"secret\s*=", re.IGNORECASE),
    re.compile(r"traceback\s*\(most recent call last\)", re.IGNORECASE),
    re.compile(r"(^|[\\/])(warehouse|work|bronze_trips)[\\/]", re.IGNORECASE),
)


def _check_value_safe(val: Any, path: str) -> None:
    if isinstance(val, str):
        for pat in _FORBIDDEN_VALUE_PATTERNS:
            if pat.search(val):
                raise ValueError(f"Forbidden sensitive/path value at {path}: {val!r}")
    elif isinstance(val, dict):
        for k, v in val.items():
            _check_value_safe(v, f"{path}.{k}")
    elif isinstance(val, list):
        for i, item in enumerate(val):
            _check_value_safe(item, f"{path}[{i}]")


def validate_portal_snapshot(payload: dict[str, Any]) -> None:
    """Recursively enforce Section 7 whitelist schema and zero leakage of paths/DSNs/errors."""
    if set(payload.keys()) != PORTAL_TOP_LEVEL_KEYS:
        extra = set(payload.keys()) - PORTAL_TOP_LEVEL_KEYS
        missing = PORTAL_TOP_LEVEL_KEYS - set(payload.keys())
        raise ValueError(f"Portal snapshot top-level key mismatch: missing={missing}, extra={extra}")

    layers = payload["layers"]
    if not isinstance(layers, dict):
        raise ValueError("layers must be a dict")
    for lname, lval in layers.items():
        if lname not in ALLOWED_LAYER_KEYS:
            raise ValueError(f"Unapproved layer key in portal snapshot: {lname}")
        if not isinstance(lval, dict) or not set(lval.keys()).issubset(ALLOWED_LAYER_METRIC_KEYS):
            raise ValueError(f"Unapproved layer metrics for {lname}: {set(lval.keys()) - ALLOWED_LAYER_METRIC_KEYS}")

    dq = payload["dq"]
    if not isinstance(dq, dict) or not set(dq.keys()).issubset(ALLOWED_DQ_KEYS):
        raise ValueError(f"Unapproved dq keys: {set(dq.keys()) - ALLOWED_DQ_KEYS}")
    if "rules" in dq:
        for item in dq["rules"]:
            if not set(item.keys()).issubset(ALLOWED_DQ_RULE_KEYS):
                raise ValueError(f"Unapproved dq.rules keys: {set(item.keys()) - ALLOWED_DQ_RULE_KEYS}")

    parity = payload["parity"]
    if not isinstance(parity, dict) or not set(parity.keys()).issubset(ALLOWED_PARITY_KEYS):
        raise ValueError(f"Unapproved parity keys: {set(parity.keys()) - ALLOWED_PARITY_KEYS}")

    bench = payload["benchmark"]
    if not isinstance(bench, dict) or not set(bench.keys()).issubset(ALLOWED_BENCHMARK_KEYS):
        raise ValueError(f"Unapproved benchmark keys: {set(bench.keys()) - ALLOWED_BENCHMARK_KEYS}")

    _check_value_safe(payload, "portal_snapshot")


def build_sanitized_portal_snapshot(
    *,
    mode: str,
    snapshot_id: str | None,
    layer_summaries: dict[str, dict[str, Any]],
    dq_summary: dict[str, Any],
    parity_summary: dict[str, Any],
    benchmark_summary: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct a strictly sanitized portal snapshot conforming to the 8-key whitelist."""
    clean_layers: dict[str, dict[str, Any]] = {}
    for lname in ("bronze", "silver", "quarantine", "gold", "offline"):
        if lname in layer_summaries:
            src = layer_summaries[lname]
            clean_layers[lname] = {
                "row_count": src.get("output_rows", src.get("row_count")),
                "file_count": src.get("file_count"),
                "total_bytes": src.get("total_bytes"),
                "mean_bytes": src.get("mean_bytes"),
                "gini": src.get("gini"),
                "top10_share": src.get("top10_share"),
            }

    clean_dq_rules = [
        {
            "rule_id": r["rule_id"],
            "passed": bool(r["passed"]),
            "status": str(r["status"]),
            "measured_value": r.get("measured_value"),
            "threshold": r.get("threshold"),
            "comparator": str(r.get("comparator", "")),
        }
        for r in dq_summary.get("rules", [])
    ]
    clean_dq = {
        "rule_version": dq_summary.get("rule_version"),
        "passed": bool(dq_summary.get("passed", False)),
        "passed_count": int(dq_summary.get("passed_count", 0)),
        "total_rules": int(dq_summary.get("total_rules", len(clean_dq_rules))),
        "failed_rules": list(dq_summary.get("failed_rules", [])),
        "quarantine_rows": int(dq_summary.get("quarantine_rows", 0)),
        "rollback_status": dq_summary.get("rollback_status", "not_triggered"),
        "fault_injection_verified": bool(dq_summary.get("fault_injection_verified", False)),
        "zero_contamination": dq_summary.get("zero_contamination"),
        "rules": clean_dq_rules,
    }

    clean_parity = {
        "passed": bool(parity_summary.get("passed", False)),
        "zero_drift": bool(parity_summary.get("zero_drift", False)),
        "coverage": parity_summary.get("coverage"),
        "expected_grid_size": parity_summary.get("expected_grid_size"),
        "matched_keys": parity_summary.get("matched_keys"),
        "missing_keys": parity_summary.get("missing_keys"),
        "extra_keys": parity_summary.get("extra_keys"),
        "total_diff_cells": parity_summary.get("total_diff_cells"),
        "global_max_abs_err": parity_summary.get("global_max_abs_err"),
    }

    b = benchmark_summary or {}
    clean_bench = {
        "sample_size": b.get("sample_size"),
        "concurrency": b.get("concurrency"),
        "warmup": b.get("warmup"),
        "p50_ms": b.get("p50_ms"),
        "p95_ms": b.get("p95_ms"),
        "p99_ms": b.get("p99_ms"),
        "cold_start_ms": b.get("cold_start_ms"),
        "throughput_rps": b.get("throughput_rps"),
        "error_rate": b.get("error_rate"),
        "passed": b.get("passed"),
    }

    payload = {
        "schema_version": PORTAL_SCHEMA_VERSION,
        "mode": mode,
        "generated_at": format_utc_iso(datetime.now(UTC)),
        "snapshot_id": snapshot_id,
        "layers": clean_layers,
        "dq": clean_dq,
        "parity": clean_parity,
        "benchmark": clean_bench,
    }
    validate_portal_snapshot(payload)
    return payload


def export_portal_snapshot(output_path: Path, payload: dict[str, Any]) -> str:
    """Validate and atomically write artifacts/portal_snapshot.json."""
    validate_portal_snapshot(payload)
    return atomic_write_json(output_path, payload)
