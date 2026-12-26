"""Canonical contracts, thresholds, schemas, and feature registry."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

CODE_VERSION = "0.1.0"
RULE_VERSION = "v1.0.0"
PORTAL_SCHEMA_VERSION = "1.0.0"

NY_TZ = ZoneInfo("America/New_York")
UTC = timezone.utc

# Quarter window: [2024-01-01 00:00:00 America/New_York, 2024-04-01 00:00:00 America/New_York)
QUARTER_START_NY = datetime(2024, 1, 1, 0, 0, 0, tzinfo=NY_TZ)
QUARTER_END_NY = datetime(2024, 4, 1, 0, 0, 0, tzinfo=NY_TZ)
QUARTER_START_UTC = QUARTER_START_NY.astimezone(UTC)  # 2024-01-01T05:00:00Z
QUARTER_END_UTC = QUARTER_END_NY.astimezone(UTC)  # 2024-04-01T04:00:00Z

# Zone domain
ZONE_MIN = 1
ZONE_MAX = 265
NUM_ZONES = 265
PSI_BUCKETS = 266  # 1..265 + unknown bucket (0)

# Full NYC TLC 2024 Q1 baseline
FULL_BASELINE_FILES = 14
FULL_BASELINE_ROWS = 9_554_778
DEMO_SEED = 2026
DEMO_ROWS_PER_MONTH = 20_000
DEMO_TOTAL_ROWS = 60_000
DEMO_TOP10_ZONES = (132, 161, 237, 236, 162, 186, 230, 142, 239, 170)
DEMO_TOP10_PROB = 0.60

# PyArrow batch scanning limit
SCAN_BATCH_SIZE = 65_536

# Feature windows and ordered 15-feature registry
FEATURE_WINDOWS: tuple[tuple[str, int], ...] = (
    ("1h", 3_600),
    ("24h", 86_400),
    ("7d", 604_800),
)

FEATURE_METRICS: tuple[str, ...] = (
    "demand",
    "mean_fare",
    "mean_tip_rate",
    "anomaly_ratio",
    "heat_percentile",
)

FEATURE_COLUMNS: tuple[str, ...] = tuple(
    f"{metric}_{win}" for win, _ in FEATURE_WINDOWS for metric in FEATURE_METRICS
)

INTEGER_FEATURE_COLUMNS: tuple[str, ...] = tuple(f"demand_{win}" for win, _ in FEATURE_WINDOWS)
FLOAT_FEATURE_COLUMNS: tuple[str, ...] = tuple(
    col for col in FEATURE_COLUMNS if col not in INTEGER_FEATURE_COLUMNS
)

PARTIAL_WINDOW_COLUMNS: tuple[str, ...] = tuple(
    f"partial_window_{win}" for win, _ in FEATURE_WINDOWS
)

PARITY_MAX_ABS_ERR = 1e-9
BENCHMARK_P95_BUDGET_MS = 15.0
MAX_ONLINE_BATCH_SIZE = 256

# Required source columns & approved lossless physical type families for DQ05
REQUIRED_SOURCE_COLUMNS: dict[str, tuple[str, ...]] = {
    "VendorID": ("int8", "int16", "int32", "int64"),
    "PULocationID": ("int8", "int16", "int32", "int64"),
    "DOLocationID": ("int8", "int16", "int32", "int64"),
    "RatecodeID": ("int8", "int16", "int32", "int64", "float", "double"),
    "payment_type": ("int8", "int16", "int32", "int64"),
    "tpep_pickup_datetime": ("timestamp",),
    "tpep_dropoff_datetime": ("timestamp",),
    "passenger_count": ("int8", "int16", "int32", "int64", "float", "double"),
    "trip_distance": ("float", "double", "decimal", "int32", "int64"),
    "fare_amount": ("float", "double", "decimal"),
    "tip_amount": ("float", "double", "decimal"),
    "total_amount": ("float", "double", "decimal"),
    "congestion_surcharge": ("float", "double", "decimal"),
}

# Versioned approved extra columns present in official NYC TLC / bronze_trips archives
APPROVED_OPTIONAL_COLUMNS: dict[str, tuple[str, ...]] = {
    "store_and_fwd_flag": ("string", "large_string"),
    "extra": ("float", "double", "decimal"),
    "mta_tax": ("float", "double", "decimal"),
    "tolls_amount": ("float", "double", "decimal"),
    "improvement_surcharge": ("float", "double", "decimal"),
    "airport_fee": ("float", "double", "decimal"),
    "Airport_fee": ("float", "double", "decimal"),
    "cbd_congestion_fee": ("float", "double", "decimal"),
    "source_month": ("string", "large_string"),
    "ingested_at": ("timestamp",),
    "known_ingest_ts": ("timestamp",),
}

# DQ rule thresholds (rule_version = v1.0.0)
@dataclass(frozen=True)
class DQThresholds:
    rule_version: str = RULE_VERSION
    dq01_null_key_max: float = 0.001  # <= 0.1%
    dq02_neg_fare_max: float = 0.05  # <= 5.0%
    dq03_over_24h_max: float = 0.005  # <= 0.5%
    dq04_daily_avg_min_ratio: float = 0.80  # >= 80%
    dq06_zone_psi_max: float = 0.20  # <= 0.20
    dq07_top10_share_max: float = 0.75  # <= 75%
    dq08_oob_quarter_max: float = 0.001  # <= 0.1%

    def to_dict(self) -> dict[str, float | str]:
        return {
            "rule_version": self.rule_version,
            "dq01_null_key_max": self.dq01_null_key_max,
            "dq02_neg_fare_max": self.dq02_neg_fare_max,
            "dq03_over_24h_max": self.dq03_over_24h_max,
            "dq04_daily_avg_min_ratio": self.dq04_daily_avg_min_ratio,
            "dq06_zone_psi_max": self.dq06_zone_psi_max,
            "dq07_top10_share_max": self.dq07_top10_share_max,
            "dq08_oob_quarter_max": self.dq08_oob_quarter_max,
        }

    def digest(self) -> str:
        payload = json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()


DEFAULT_DQ_THRESHOLDS = DQThresholds()

# 10-node DAG topology
DAG_NODES: tuple[str, ...] = (
    "discover",
    "bronze",
    "classify",
    "quality",
    "gold",
    "offline",
    "stage_online",
    "parity",
    "publish",
    "audit",
)

DAG_EDGES: tuple[tuple[str, str], ...] = tuple(
    (DAG_NODES[i], DAG_NODES[i + 1]) for i in range(len(DAG_NODES) - 1)
)

PORTAL_TOP_LEVEL_KEYS: frozenset[str] = frozenset(
    {
        "schema_version",
        "mode",
        "generated_at",
        "snapshot_id",
        "layers",
        "dq",
        "parity",
        "benchmark",
    }
)
