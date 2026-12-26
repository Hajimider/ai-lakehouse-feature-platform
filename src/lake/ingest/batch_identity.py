"""Deterministic batch identity and logical partition replacement."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from typing import Any


def compute_batch_id(
    mode: str,
    input_digests: Iterable[tuple[str, str]],
    logical_batch: str,
    code_version: str,
    params: Mapping[str, Any],
    rule_digest: str,
) -> str:
    """Compute SHA-256 batch_id from mode, sorted input digests, logical batch,
    code version, parameters, and rule digest.

    Wall-clock execution time, host, and retry counts are excluded so retries
    preserve identical batch identity.
    """
    sorted_inputs = sorted((str(k), str(v)) for k, v in input_digests)
    canonical = {
        "mode": mode,
        "inputs": sorted_inputs,
        "logical_batch": logical_batch,
        "code_version": code_version,
        "params": params,
        "rule_digest": rule_digest,
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def apply_partition_revisions(
    existing_entries: list[dict[str, Any]],
    revised_entries: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Replace files by logical partition instead of accumulating old and new partitions."""
    revised_partitions = {e["logical_partition"] for e in revised_entries}
    kept = [e for e in existing_entries if e["logical_partition"] not in revised_partitions]
    merged = kept + list(revised_entries)
    merged.sort(key=lambda e: e["relative_path"])
    return merged
