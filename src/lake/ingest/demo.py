"""Deterministic --demo dataset generator (PCG64 seed=2026, 60,000 rows)."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from lake.contracts import (
    DEMO_ROWS_PER_MONTH,
    DEMO_SEED,
    DEMO_TOP10_PROB,
    DEMO_TOP10_ZONES,
    ZONE_MAX,
    ZONE_MIN,
)

DEMO_ARROW_SCHEMA = pa.schema(
    [
        pa.field("VendorID", pa.int32()),
        pa.field("tpep_pickup_datetime", pa.timestamp("us")),
        pa.field("tpep_dropoff_datetime", pa.timestamp("us")),
        pa.field("passenger_count", pa.int64()),
        pa.field("trip_distance", pa.float64()),
        pa.field("RatecodeID", pa.int64()),
        pa.field("PULocationID", pa.int32()),
        pa.field("DOLocationID", pa.int32()),
        pa.field("payment_type", pa.int64()),
        pa.field("fare_amount", pa.float64()),
        pa.field("tip_amount", pa.float64()),
        pa.field("total_amount", pa.float64()),
        pa.field("congestion_surcharge", pa.float64()),
    ]
)


def _zone_probabilities() -> tuple[np.ndarray, np.ndarray]:
    zones = np.arange(ZONE_MIN, ZONE_MAX + 1, dtype=np.int32)
    top_set = set(DEMO_TOP10_ZONES)
    probs = np.empty(len(zones), dtype=np.float64)
    per_top = DEMO_TOP10_PROB / len(top_set)
    per_rest = (1.0 - DEMO_TOP10_PROB) / (len(zones) - len(top_set))
    for i, z in enumerate(zones):
        probs[i] = per_top if int(z) in top_set else per_rest
    probs /= probs.sum()
    return zones, probs


def _build_month_table(
    rng: np.random.Generator,
    year: int,
    month: int,
    n_rows: int,
    zones: np.ndarray,
    probs: np.ndarray,
) -> pa.Table:
    month_start = datetime(year, month, 1, 0, 0, 0)
    next_month = datetime(year, month + 1, 1, 0, 0, 0) if month < 12 else datetime(year + 1, 1, 1, 0, 0, 0)
    total_sec = int((next_month - month_start).total_seconds())

    # Reserve a few deterministic empty hours (e.g., day 5 hour 03:00 NY) to exercise empty-hour grid
    empty_hour_start_sec = 4 * 86_400 + 3 * 3_600
    empty_hour_end_sec = empty_hour_start_sec + 3_600

    # Generate pickup offsets in seconds; avoid March 10 02:00..03:00 DST gap for normal trips
    pickup_secs = rng.integers(0, total_sec, size=n_rows, dtype=np.int64)
    in_empty = (pickup_secs >= empty_hour_start_sec) & (pickup_secs < empty_hour_end_sec)
    pickup_secs = np.where(in_empty, pickup_secs + 3_600, pickup_secs)

    if month == 3:
        # 2024-03-10 02:00..03:00 NY is nonexistent DST gap: offset from Mar 1 = 9*86400 + 2*3600
        dst_start = 9 * 86_400 + 2 * 3_600
        dst_end = dst_start + 3_600
        in_dst = (pickup_secs >= dst_start) & (pickup_secs < dst_end)
        pickup_secs = np.where(in_dst, pickup_secs + 3_600, pickup_secs)

    pickup_us = pickup_secs * 1_000_000 + rng.integers(0, 1_000_000, size=n_rows, dtype=np.int64)
    durations_sec = rng.integers(120, 2_700, size=n_rows, dtype=np.int64)
    dropoff_us = pickup_us + durations_sec * 1_000_000

    base_us = int((month_start - datetime(1970, 1, 1)).total_seconds()) * 1_000_000
    pickup_epoch_us = base_us + pickup_us
    dropoff_epoch_us = base_us + dropoff_us

    # Keep dropoff out of March 10 02:00..03:00 DST gap for normal rows
    if month == 3:
        dst_start_us = base_us + (9 * 86_400 + 2 * 3_600) * 1_000_000
        dst_end_us = dst_start_us + 3_600 * 1_000_000
        do_in_dst = (dropoff_epoch_us >= dst_start_us) & (dropoff_epoch_us < dst_end_us)
        dropoff_epoch_us = np.where(do_in_dst, dropoff_epoch_us + 3_600 * 1_000_000, dropoff_epoch_us)

    pu_zones = rng.choice(zones, size=n_rows, p=probs).astype(np.int32)
    do_zones = rng.choice(zones, size=n_rows, p=probs).astype(np.int32)
    vendors = rng.choice(np.array([1, 2], dtype=np.int32), size=n_rows, p=[0.25, 0.75])
    passengers = rng.integers(1, 5, size=n_rows, dtype=np.int64)
    ratecodes = rng.choice(np.array([1, 2, 3, 5], dtype=np.int64), size=n_rows, p=[0.92, 0.05, 0.02, 0.01])
    payment_types = rng.choice(np.array([1, 2, 3, 4], dtype=np.int64), size=n_rows, p=[0.80, 0.17, 0.02, 0.01])

    trip_distance = np.round(rng.lognormal(mean=0.9, sigma=0.6, size=n_rows), 2)
    fare_amount = np.round(3.0 + trip_distance * 3.2 + rng.uniform(0.0, 5.0, size=n_rows), 2)
    tip_rate = np.where(payment_types == 1, rng.uniform(0.10, 0.25, size=n_rows), 0.0)
    tip_amount = np.round(fare_amount * tip_rate, 2)
    congestion = np.where(np.isin(pu_zones, DEMO_TOP10_ZONES), 2.5, 0.0)
    total_amount = np.round(fare_amount + tip_amount + congestion + 1.5, 2)

    # Inject explicit boundary samples (month boundary, window boundary +/- 1us, DST boundary)
    def _epoch_us(dt: datetime) -> int:
        return int((dt - datetime(1970, 1, 1)).total_seconds() * 1_000_000) + dt.microsecond

    boundary_specs: list[tuple[datetime, int]] = [
        (month_start, 600),  # exact month start
        (month_start + timedelta(hours=12) - timedelta(microseconds=1), 600),  # window end - 1us
        (month_start + timedelta(hours=12), 600),  # exact window boundary
        (month_start + timedelta(hours=12, microseconds=1), 600),  # window boundary + 1us
        (next_month - timedelta(seconds=1), 300),  # month end boundary
    ]
    if month == 3:
        # DST spring-forward boundary samples: right before 02:00 and right at 03:00 NY
        boundary_specs.append((datetime(2024, 3, 10, 1, 59, 59), 300))  # crosses into 03:04:59
        boundary_specs.append((datetime(2024, 3, 10, 3, 0, 0), 600))  # exact post-DST hour

    for idx, (pu_dt, dur_s) in enumerate(boundary_specs):
        pickup_epoch_us[idx] = _epoch_us(pu_dt)
        do_dt = pu_dt + timedelta(seconds=dur_s)
        if month == 3 and datetime(2024, 3, 10, 2, 0, 0) <= do_dt < datetime(2024, 3, 10, 3, 0, 0):
            do_dt += timedelta(hours=1)
        dropoff_epoch_us[idx] = _epoch_us(do_dt)
        pu_zones[idx] = DEMO_TOP10_ZONES[0]
        fare_amount[idx] = 20.0
        tip_amount[idx] = 4.0
        total_amount[idx] = 28.0

    # Inject a small, realistic set of quarantined rows well within DQ thresholds:
    # - 1.0% negative fares (<= 5.0% DQ02)
    # - 0.05% >24h duration (<= 0.5% DQ03)
    # - 0.02% null PULocationID (<= 0.1% DQ01)
    # - 2 nonexistent DST rows in March (quarantined by DST rule)
    neg_start = 100
    neg_count = int(n_rows * 0.01)  # 200 rows per month
    fare_amount[neg_start : neg_start + neg_count] = -np.abs(fare_amount[neg_start : neg_start + neg_count])
    total_amount[neg_start : neg_start + neg_count] = fare_amount[neg_start : neg_start + neg_count]

    long_start = neg_start + neg_count
    long_count = 10  # 0.05%
    dropoff_epoch_us[long_start : long_start + long_count] = (
        pickup_epoch_us[long_start : long_start + long_count] + 26 * 3_600 * 1_000_000
    )

    pu_list: list[int | None] = pu_zones.tolist()
    null_start = long_start + long_count
    for idx in range(null_start, null_start + 4):  # 0.02%
        pu_list[idx] = None

    if month == 3:
        dst_bad_idx = null_start + 4
        pickup_epoch_us[dst_bad_idx] = _epoch_us(datetime(2024, 3, 10, 2, 30, 0))
        dropoff_epoch_us[dst_bad_idx] = _epoch_us(datetime(2024, 3, 10, 3, 15, 0))
        pickup_epoch_us[dst_bad_idx + 1] = _epoch_us(datetime(2024, 3, 10, 1, 45, 0))
        dropoff_epoch_us[dst_bad_idx + 1] = _epoch_us(datetime(2024, 3, 10, 2, 15, 0))

    return pa.Table.from_arrays(
        [
            pa.array(vendors, type=pa.int32()),
            pa.array(pickup_epoch_us, type=pa.timestamp("us")),
            pa.array(dropoff_epoch_us, type=pa.timestamp("us")),
            pa.array(passengers, type=pa.int64()),
            pa.array(trip_distance, type=pa.float64()),
            pa.array(ratecodes, type=pa.int64()),
            pa.array(pu_list, type=pa.int32()),
            pa.array(do_zones, type=pa.int32()),
            pa.array(payment_types, type=pa.int64()),
            pa.array(fare_amount, type=pa.float64()),
            pa.array(tip_amount, type=pa.float64()),
            pa.array(total_amount, type=pa.float64()),
            pa.array(congestion, type=pa.float64()),
        ],
        schema=DEMO_ARROW_SCHEMA,
    )


def generate_demo_dataset(out_dir: Path, seed: int = DEMO_SEED) -> list[Path]:
    """Deterministically generate 60,000 demo rows (2024-01..03, 20,000/month) via PCG64(seed)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(np.random.PCG64(seed))
    zones, probs = _zone_probabilities()

    written: list[Path] = []
    for month in (1, 2, 3):
        part_dir = out_dir / f"month=2024-{month:02d}"
        part_dir.mkdir(parents=True, exist_ok=True)
        target = part_dir / f"demo_2024_{month:02d}.parquet"
        table = _build_month_table(rng, 2024, month, DEMO_ROWS_PER_MONTH, zones, probs)
        tmp = part_dir / f".tmp_demo_2024_{month:02d}.parquet"
        pq.write_table(table, tmp, compression="snappy")
        os.replace(tmp, target)
        written.append(target)
    return written
