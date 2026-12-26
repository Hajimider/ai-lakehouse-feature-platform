"""Read-only Parquet discovery, PyArrow footer inspection, and batch streaming."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from lake.contracts import (
    FULL_BASELINE_FILES,
    FULL_BASELINE_ROWS,
    SCAN_BATCH_SIZE,
)


@dataclass(frozen=True)
class ColumnTypeInfo:
    name: str
    arrow_type: str
    timezone: str | None


@dataclass(frozen=True)
class DiscoveredFile:
    relative_path: str
    logical_partition: str
    byte_size: int
    sha256: str
    num_rows: int
    num_row_groups: int
    row_group_row_counts: list[int]
    columns: list[dict[str, Any]]
    parseable: bool
    parse_error: str | None = None

    def to_manifest_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DiscoveryReport:
    mode: str
    files: list[DiscoveredFile]
    total_files: int
    total_rows: int
    total_bytes: int
    parse_errors: list[dict[str, str]]
    baseline_verified: bool
    baseline_error: str | None = None
    available_ts_proxy: str = "dropoff_ts_for_historical_archive"

    def to_manifest_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "total_files": self.total_files,
            "total_rows": self.total_rows,
            "total_bytes": self.total_bytes,
            "baseline_verified": self.baseline_verified,
            "baseline_error": self.baseline_error,
            "available_ts_proxy": self.available_ts_proxy,
            "parse_errors": self.parse_errors,
            "files": [f.to_manifest_dict() for f in self.files],
        }


def compute_file_sha256(path: Path, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def infer_logical_partition(rel_posix: str) -> str:
    """Extract logical partition name from relative path (e.g. month=2024-01 or parent folder)."""
    parts = rel_posix.split("/")
    for part in parts[:-1]:
        if "=" in part:
            return part.split("=", 1)[1]
    if len(parts) > 1:
        return parts[-2]
    return Path(rel_posix).stem


def inspect_parquet_file(file_path: Path, root_dir: Path) -> DiscoveredFile:
    """Inspect Parquet footer strictly read-only without modifying source directory."""
    rel = file_path.resolve().relative_to(root_dir.resolve()).as_posix()
    logical_partition = infer_logical_partition(rel)
    byte_size = file_path.stat().st_size
    sha256 = compute_file_sha256(file_path)

    try:
        pf = pq.ParquetFile(file_path)
        meta = pf.metadata
        arrow_schema = pf.schema_arrow
        rg_counts = [meta.row_group(i).num_rows for i in range(meta.num_row_groups)]
        cols: list[dict[str, Any]] = []
        for field in arrow_schema:
            tz = field.type.tz if pa.types.is_timestamp(field.type) else None
            cols.append(
                {
                    "name": field.name,
                    "arrow_type": str(field.type),
                    "timezone": tz,
                }
            )
        return DiscoveredFile(
            relative_path=rel,
            logical_partition=logical_partition,
            byte_size=byte_size,
            sha256=sha256,
            num_rows=meta.num_rows,
            num_row_groups=meta.num_row_groups,
            row_group_row_counts=rg_counts,
            columns=cols,
            parseable=True,
            parse_error=None,
        )
    except Exception as exc:  # noqa: BLE001
        return DiscoveredFile(
            relative_path=rel,
            logical_partition=logical_partition,
            byte_size=byte_size,
            sha256=sha256,
            num_rows=0,
            num_row_groups=0,
            row_group_row_counts=[],
            columns=[],
            parseable=False,
            parse_error=f"{type(exc).__name__}: {exc}",
        )


def discover_source_files(
    source_dir: Path,
    mode: str,
    enforce_full_baseline: bool = True,
) -> DiscoveryReport:
    """Discover and verify all Parquet files under source_dir strictly read-only."""
    if not source_dir.exists():
        return DiscoveryReport(
            mode=mode,
            files=[],
            total_files=0,
            total_rows=0,
            total_bytes=0,
            parse_errors=[{"file": ".", "error": "source_directory_missing"}],
            baseline_verified=False,
            baseline_error="source_directory_missing",
        )

    parquet_paths = sorted(
        source_dir.rglob("*.parquet"),
        key=lambda p: p.resolve().relative_to(source_dir.resolve()).as_posix(),
    )
    discovered: list[DiscoveredFile] = []
    parse_errors: list[dict[str, str]] = []
    for p in parquet_paths:
        info = inspect_parquet_file(p, source_dir)
        discovered.append(info)
        if not info.parseable:
            parse_errors.append(
                {
                    "relative_path": info.relative_path,
                    "error": info.parse_error or "unparseable_parquet",
                }
            )

    total_files = len(discovered)
    total_rows = sum(f.num_rows for f in discovered)
    total_bytes = sum(f.byte_size for f in discovered)

    baseline_verified = True
    baseline_error: str | None = None
    if parse_errors:
        baseline_verified = False
        baseline_error = f"unparseable_files:{len(parse_errors)}"
    elif mode == "full" and enforce_full_baseline:
        if total_files != FULL_BASELINE_FILES or total_rows != FULL_BASELINE_ROWS:
            baseline_verified = False
            baseline_error = (
                f"baseline_mismatch:expected_files={FULL_BASELINE_FILES},"
                f"actual_files={total_files},expected_rows={FULL_BASELINE_ROWS},"
                f"actual_rows={total_rows}"
            )

    return DiscoveryReport(
        mode=mode,
        files=discovered,
        total_files=total_files,
        total_rows=total_rows,
        total_bytes=total_bytes,
        parse_errors=parse_errors,
        baseline_verified=baseline_verified,
        baseline_error=baseline_error,
    )


def compute_source_row_id(file_sha256: str, row_group: int, row_in_group: int) -> str:
    """Canonical SHA-256 identity for a single physical source row."""
    raw = f"{file_sha256}:{row_group}:{row_in_group}".encode()
    return hashlib.sha256(raw).hexdigest()


def iter_source_batches(
    file_path: Path,
    file_sha256: str,
    batch_size: int = SCAN_BATCH_SIZE,
) -> Iterator[tuple[int, int, pa.RecordBatch]]:
    """Stream a Parquet file sequentially by row group with at most 65,536 rows per batch.

    Yields (row_group_idx, start_row_in_group, record_batch).
    """
    pf = pq.ParquetFile(file_path)
    for rg_idx in range(pf.metadata.num_row_groups):
        row_offset = 0
        for batch in pf.iter_batches(batch_size=min(batch_size, SCAN_BATCH_SIZE), row_groups=[rg_idx]):
            yield rg_idx, row_offset, batch
            row_offset += batch.num_rows
