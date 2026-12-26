"""Immutable snapshot directories, atomic manifest writes, and file skew metrics."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from lake.ingest.source import compute_file_sha256


def compute_snapshot_id(
    parent_snapshot_id: str | None,
    batch_id: str,
    output_logical_digest: str,
) -> str:
    """Deterministic snapshot ID from parent key, batch_id, and output logical digest.

    Excludes wall-clock timestamps, hostnames, and retry counts.
    """
    payload = json.dumps(
        {
            "parent_snapshot_id": parent_snapshot_id,
            "batch_id": batch_id,
            "output_logical_digest": output_logical_digest,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return f"snap_{hashlib.sha256(payload).hexdigest()[:16]}"


def compute_gini_and_top10(file_sizes: list[int]) -> tuple[float | None, float | None]:
    """Compute exact file-size Gini coefficient and Top-10 byte share.

    Spec Section 7:
    Sort valid Parquet byte sizes ascending as x_1..x_n.
    Gini = sum((2*i - n - 1) * x_i) / (n * sum(x_i))
    Top10 = sum(largest 10 files) / sum(x_i)
    Returns (None, None) when empty or total bytes == 0.
    """
    if not file_sizes:
        return None, None
    xs = sorted(int(s) for s in file_sizes if int(s) >= 0)
    n = len(xs)
    total = sum(xs)
    if n == 0 or total == 0:
        return None, None
    numer = sum((2 * i - n - 1) * x for i, x in enumerate(xs, start=1))
    gini = numer / (n * total)
    top10_share = sum(xs[-10:]) / total
    return float(gini), float(top10_share)


def atomic_write_json(path: Path, data: dict[str, Any]) -> str:
    """Write JSON to a same-volume temp file and atomically replace target. Returns SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(data, indent=2, sort_keys=True, ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    tmp = path.parent / f".{path.name}.tmp.{uuid.uuid4().hex[:8]}"
    with tmp.open("wb") as fh:
        fh.write(raw)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    return digest


def load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def atomic_publish_dir(staging_dir: Path, target_dir: Path) -> None:
    """Atomically promote a completed staging directory to its immutable target path.

    If an identical immutable snapshot directory already exists, leave it untouched
    and remove the redundant staging directory.
    """
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    if target_dir.exists():
        shutil.rmtree(staging_dir, ignore_errors=True)
        return
    os.replace(staging_dir, target_dir)


def collect_parquet_file_entries(layer_dir: Path, base_dir: Path) -> list[dict[str, Any]]:
    """Collect relative path, byte size, SHA-256, and row count for every Parquet file."""
    entries: list[dict[str, Any]] = []
    for p in sorted(layer_dir.rglob("*.parquet")):
        pf = pq.ParquetFile(p)
        rel = p.resolve().relative_to(base_dir.resolve()).as_posix()
        entries.append(
            {
                "relative_path": rel,
                "byte_size": p.stat().st_size,
                "sha256": compute_file_sha256(p),
                "num_rows": pf.metadata.num_rows,
            }
        )
    return entries


def build_layer_manifest(
    layer: str,
    snapshot_id: str,
    parent_snapshot_id: str | None,
    batch_id: str,
    rule_version: str,
    schema_digest: str,
    event_start_ts: str | None,
    event_end_ts: str | None,
    input_rows: int,
    output_rows: int,
    files: list[dict[str, Any]],
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    sizes = [int(f["byte_size"]) for f in files]
    gini, top10 = compute_gini_and_top10(sizes)
    mean_bytes = (sum(sizes) / len(sizes)) if sizes else None
    manifest: dict[str, Any] = {
        "layer": layer,
        "snapshot_id": snapshot_id,
        "parent_snapshot_id": parent_snapshot_id,
        "batch_id": batch_id,
        "rule_version": rule_version,
        "schema_digest": schema_digest,
        "event_start_ts": event_start_ts,
        "event_end_ts": event_end_ts,
        "input_rows": int(input_rows),
        "output_rows": int(output_rows),
        "file_count": len(files),
        "total_bytes": sum(sizes),
        "mean_bytes": mean_bytes,
        "gini": gini,
        "top10_share": top10,
        "files": files,
    }
    if extra:
        manifest.update(extra)
    return manifest


def build_root_manifest(
    mode: str,
    snapshot_id: str,
    parent_snapshot_id: str | None,
    batch_id: str,
    rule_version: str,
    schema_digest: str,
    event_start_ts: str | None,
    event_end_ts: str | None,
    layer_manifest_relpaths: dict[str, str],
    layer_summaries: dict[str, dict[str, Any]],
    available_ts_proxy: str = "dropoff_ts_for_historical_archive",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    root: dict[str, Any] = {
        "mode": mode,
        "snapshot_id": snapshot_id,
        "parent_snapshot_id": parent_snapshot_id,
        "batch_id": batch_id,
        "rule_version": rule_version,
        "schema_digest": schema_digest,
        "event_start_ts": event_start_ts,
        "event_end_ts": event_end_ts,
        "available_ts_proxy": available_ts_proxy,
        "layers": layer_manifest_relpaths,
        "layer_summaries": layer_summaries,
    }
    if extra:
        root.update(extra)
    return root


def verify_manifest_files(manifest: dict[str, Any], base_dir: Path) -> tuple[bool, list[str]]:
    """Verify every file referenced in a layer manifest exists, matches size & SHA-256."""
    errors: list[str] = []
    for entry in manifest.get("files", []):
        rel = entry["relative_path"]
        p = Path(rel)
        if p.is_absolute():
            errors.append(f"absolute_path_forbidden:{rel}")
            continue
        full = (base_dir / rel).resolve()
        if not full.exists():
            errors.append(f"missing_file:{rel}")
            continue
        actual_size = full.stat().st_size
        if actual_size != int(entry["byte_size"]):
            errors.append(f"size_mismatch:{rel}:{actual_size}!={entry['byte_size']}")
            continue
        actual_sha = compute_file_sha256(full)
        if actual_sha != entry["sha256"]:
            errors.append(f"sha256_mismatch:{rel}")
    return len(errors) == 0, errors


def compute_schema_digest(parquet_path: Path) -> str:
    pf = pq.ParquetFile(parquet_path)
    items = [(f.name, str(f.type), f.nullable) for f in pf.schema_arrow]
    raw = json.dumps(items, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()
