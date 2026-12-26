"""Shared pytest fixtures and synthetic Parquet helpers."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lake.config import Settings, load_settings
from lake.ingest.demo import DEMO_ARROW_SCHEMA


@pytest.fixture
def tmp_settings(tmp_path: Path) -> Settings:
    """Isolated per-test settings rooted in tmp_path (never touches repo warehouse/artifacts)."""
    project_root = Path(__file__).resolve().parents[1]
    return Settings(
        project_root=project_root,
        source_dir=tmp_path / "source",
        warehouse_dir=tmp_path / "warehouse",
        work_dir=tmp_path / "work",
        artifacts_dir=tmp_path / "artifacts",
        sql_dir=project_root / "sql",
        portal_dir=tmp_path / "portal",
        database_url=None,
        readonly_database_url=None,
        pg_schema="fs",
        default_mode="demo",
        api_pool_min=1,
        api_pool_max=4,
    )


def write_trips_parquet(
    path: Path,
    rows: list[dict[str, Any]],
    extra_fields: list[pa.Field] | None = None,
) -> Path:
    """Write a synthetic NYC TLC Parquet file using standard columns plus optional extra fields."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(DEMO_ARROW_SCHEMA)
    if extra_fields:
        fields.extend(extra_fields)
    schema = pa.schema(fields)

    defaults: dict[str, Any] = {
        "VendorID": 1,
        "tpep_pickup_datetime": datetime(2024, 1, 10, 10, 0, 0),
        "tpep_dropoff_datetime": datetime(2024, 1, 10, 10, 15, 0),
        "passenger_count": 1,
        "trip_distance": 2.5,
        "RatecodeID": 1,
        "PULocationID": 132,
        "DOLocationID": 161,
        "payment_type": 1,
        "fare_amount": 15.0,
        "tip_amount": 3.0,
        "total_amount": 22.0,
        "congestion_surcharge": 2.5,
    }
    cols: dict[str, list[Any]] = {f.name: [] for f in schema}
    for r in rows:
        for f in schema:
            cols[f.name].append(r.get(f.name, defaults.get(f.name)))

    arrays = [pa.array(cols[f.name], type=f.type) for f in schema]
    table = pa.Table.from_arrays(arrays, schema=schema)
    pq.write_table(table, path, compression="snappy")
    return path


def make_clean_batch_rows(n: int = 1000, start: datetime | None = None) -> list[dict[str, Any]]:
    base = start or datetime(2024, 1, 10, 8, 0, 0)
    rows: list[dict[str, Any]] = []
    for i in range(n):
        pu = base + timedelta(minutes=i % 720)
        do = pu + timedelta(minutes=12)
        rows.append(
            {
                "PULocationID": (i % 265) + 1,
                "DOLocationID": ((i + 7) % 265) + 1,
                "tpep_pickup_datetime": pu,
                "tpep_dropoff_datetime": do,
                "fare_amount": 20.0,
                "tip_amount": 4.0,
                "total_amount": 28.0,
                "congestion_surcharge": 2.5,
            }
        )
    return rows


@pytest.fixture
def base_settings() -> Settings:
    return load_settings()
