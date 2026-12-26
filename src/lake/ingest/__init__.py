"""Ingest layer: read-only source discovery, demo generation, and batch identity."""

from lake.ingest.batch_identity import apply_partition_revisions, compute_batch_id
from lake.ingest.demo import generate_demo_dataset
from lake.ingest.source import DiscoveredFile, DiscoveryReport, discover_source_files

__all__ = [
    "DiscoveredFile",
    "DiscoveryReport",
    "apply_partition_revisions",
    "compute_batch_id",
    "discover_source_files",
    "generate_demo_dataset",
]
