"""Tests for deterministic demo seed, batch identity, partition replacement, conservation & file skew."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from lake.contracts import DEMO_SEED, DEMO_TOP10_ZONES, DEMO_TOTAL_ROWS
from lake.ingest.batch_identity import apply_partition_revisions, compute_batch_id
from lake.ingest.demo import generate_demo_dataset
from lake.ingest.source import compute_file_sha256, discover_source_files
from lake.storage.layers import classify_bronze_to_silver_quarantine, materialize_bronze
from lake.storage.versioning import compute_gini_and_top10
from tests.conftest import write_trips_parquet


def test_demo_seed_reproducibility_and_properties(tmp_path: Path) -> None:
    d1 = tmp_path / "run1"
    d2 = tmp_path / "run2"
    f1 = generate_demo_dataset(d1, seed=DEMO_SEED)
    f2 = generate_demo_dataset(d2, seed=DEMO_SEED)

    assert len(f1) == 3
    for p1, p2 in zip(f1, f2, strict=True):
        assert compute_file_sha256(p1) == compute_file_sha256(p2)

    disc = discover_source_files(d1, mode="demo")
    assert disc.total_files == 3
    assert disc.total_rows == DEMO_TOTAL_ROWS
    assert disc.baseline_verified is True

    # Verify top10 share near 0.60 and empty hour exists
    con = duckdb.connect()
    p_glob = "'" + (d1 / "*" / "*.parquet").resolve().as_posix() + "'"
    top_list = ",".join(str(z) for z in DEMO_TOP10_ZONES)
    top_share = con.execute(
        f"SELECT COUNT(*) FILTER (WHERE PULocationID IN ({top_list})) * 1.0 / COUNT(*) FROM read_parquet({p_glob})"
    ).fetchone()[0]
    assert 0.57 <= float(top_share) <= 0.63

    # Day 5 hour 03:00 in Jan is reserved empty
    empty_cnt = con.execute(
        f"""
        SELECT COUNT(*) FROM read_parquet({p_glob})
        WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-05 03:00:00'
          AND tpep_pickup_datetime < TIMESTAMP '2024-01-05 04:00:00'
        """
    ).fetchone()[0]
    assert int(empty_cnt) == 0
    con.close()


def test_partition_replacement_and_batch_id_determinism() -> None:
    existing = [
        {"logical_partition": "2024-01", "relative_path": "m=2024-01/a.parquet", "sha256": "aaa"},
        {"logical_partition": "2024-02", "relative_path": "m=2024-02/b.parquet", "sha256": "bbb"},
        {"logical_partition": "2024-03", "relative_path": "m=2024-03/c.parquet", "sha256": "ccc"},
    ]
    revised = [
        {"logical_partition": "2024-03", "relative_path": "m=2024-03/c_v2.parquet", "sha256": "ccc2"},
    ]
    merged = apply_partition_revisions(existing, revised)
    assert len(merged) == 3
    assert [m["sha256"] for m in merged] == ["aaa", "bbb", "ccc2"]

    b1 = compute_batch_id("demo", [("a", "1"), ("b", "2")], "2024_q1", "0.1.0", {"k": 1}, "rule1")
    b2 = compute_batch_id("demo", [("b", "2"), ("a", "1")], "2024_q1", "0.1.0", {"k": 1}, "rule1")
    b3 = compute_batch_id("demo", [("a", "1"), ("b", "2")], "2024_q1", "0.1.0", {"k": 1}, "rule2")
    assert b1 == b2
    assert b1 != b3


def test_row_conservation_and_duplicate_payload_identity(tmp_path: Path) -> None:
    src = tmp_path / "src"
    # Two completely identical normal rows + 2 abnormal rows -> all 4 get distinct source_row_id!
    rows = [
        {
            "PULocationID": 100,
            "tpep_pickup_datetime": datetime(2024, 1, 15, 10, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 15, 10, 15, 0),
            "fare_amount": 15.0,
            "tip_amount": 3.0,
            "total_amount": 20.5,
        },
        {
            "PULocationID": 100,
            "tpep_pickup_datetime": datetime(2024, 1, 15, 10, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 15, 10, 15, 0),
            "fare_amount": 15.0,
            "tip_amount": 3.0,
            "total_amount": 20.5,
        },
        {
            "PULocationID": 100,
            "tpep_pickup_datetime": datetime(2024, 1, 15, 11, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 15, 11, 15, 0),
            "fare_amount": -10.0,
            "tip_amount": 0.0,
            "total_amount": -10.0,
        },
        {
            "PULocationID": None,
            "tpep_pickup_datetime": datetime(2024, 1, 15, 12, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 15, 12, 15, 0),
            "fare_amount": 12.0,
            "tip_amount": 2.0,
            "total_amount": 16.5,
        },
    ]
    write_trips_parquet(src / "month=2024-01" / "part.parquet", rows)
    disc = discover_source_files(src, mode="demo")

    con = duckdb.connect()
    try:
        b_stats = materialize_bronze(con, src, disc.files, "batch_test", tmp_path / "bronze")
        assert b_stats["bronze_rows"] == 4
        assert b_stats["distinct_keys"] == 4

        c_stats = classify_bronze_to_silver_quarantine(
            con, b_stats["output_path"], tmp_path / "silver", tmp_path / "quarantine"
        )
        assert c_stats["conservation_verified"] is True
        assert c_stats["silver_rows"] == 2
        assert c_stats["quarantine_rows"] == 2
        assert c_stats["quarantine_reasons"]["negative_fare"] == 1
        assert c_stats["quarantine_reasons"]["null_key"] == 1
    finally:
        con.close()


def test_file_size_gini_and_top10() -> None:
    assert compute_gini_and_top10([]) == (None, None)
    assert compute_gini_and_top10([0, 0, 0]) == (None, None)

    g_eq, t_eq = compute_gini_and_top10([100, 100, 100, 100])
    assert g_eq == pytest.approx(0.0, abs=1e-12)
    assert t_eq == pytest.approx(1.0, abs=1e-12)

    sizes = [1] * 10 + [100]
    g, top10 = compute_gini_and_top10(sizes)
    assert g is not None and 0.80 < g < 0.85
    assert top10 == pytest.approx(109 / 110, abs=1e-12)
