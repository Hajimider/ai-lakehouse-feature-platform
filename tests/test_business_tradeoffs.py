"""Unit tests for offline business trade-offs and weekly feature ops reporting."""

from __future__ import annotations

import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pytest

from lake.features.pit import materialize_hourly_features_accelerated
from lake.ingest.source import discover_source_files
from lake.ops.business_tradeoffs import (
    COST_TRADEOFF_FIELDNAMES,
    REPORT_SCOPE_LABEL,
    WEEKLY_REPORT_FIELDNAMES,
    assert_no_absolute_path_leaks,
    compute_gini,
    run_business_tradeoffs_pipeline,
)
from lake.storage.layers import (
    build_gold_layer,
    classify_bronze_to_silver_quarantine,
    materialize_bronze,
)
from tests.conftest import write_trips_parquet


def _build_synthetic_snapshot(tmp_path: Path) -> tuple[Path, Path, Path, str]:
    """Create a lightweight multi-week synthetic warehouse snapshot for fast CI testing."""
    source_dir = tmp_path / "source"
    warehouse_dir = tmp_path / "warehouse"
    artifacts_dir = tmp_path / "artifacts"
    reports_dir = tmp_path / "reports"
    snapshot_id = "snap_synth_test_001"
    snap_dir = warehouse_dir / "demo" / snapshot_id

    rows = []
    # 16 days of trips starting 2024-01-01 00:00 America/New_York (2024-01-01T05:00:00Z)
    base_ny = datetime(2024, 1, 1, 1, 0, 0)
    for day in range(16):
        for i in range(12):
            pu = base_ny + timedelta(days=day, hours=(i * 2) % 24, minutes=45 if i % 3 == 0 else 10)
            # Every 3rd trip crosses an hour boundary (in-flight at next hour mark!)
            dur_min = 30 if i % 3 == 0 else 12
            do = pu + timedelta(minutes=dur_min)
            zone = 132 if i % 2 == 0 else (161 if i % 5 == 0 else 10 + (i % 15))
            fare = -12.0 if (day == 15 and i == 0) else 18.5
            rows.append(
                {
                    "PULocationID": zone,
                    "DOLocationID": 237,
                    "tpep_pickup_datetime": pu,
                    "tpep_dropoff_datetime": do,
                    "fare_amount": fare,
                    "tip_amount": 3.0 if fare > 0 else 0.0,
                    "total_amount": fare + 5.5,
                    "congestion_surcharge": 2.5,
                }
            )

    # Add 2 pre-quarter NYE 168h-window locatable anomalies (2023-12-31 23:15 EST)
    for idx in range(2):
        rows.append(
            {
                "PULocationID": 132,
                "DOLocationID": 161,
                "tpep_pickup_datetime": datetime(2023, 12, 31, 23, 15 + idx, 0),
                "tpep_dropoff_datetime": datetime(2023, 12, 31, 23, 25 + idx, 0),
                "fare_amount": 20.0,
                "tip_amount": 4.0,
                "total_amount": 26.5,
                "congestion_surcharge": 2.5,
            }
        )

    write_trips_parquet(source_dir / "synth_q1.parquet", rows)
    discovered = discover_source_files(source_dir, mode="demo")

    con = duckdb.connect()
    try:
        bronze_res = materialize_bronze(
            con=con,
            source_dir=source_dir,
            files=discovered.files,
            batch_id="batch_synth_001",
            bronze_dir=snap_dir / "bronze",
        )
        cls_res = classify_bronze_to_silver_quarantine(
            con=con,
            bronze_glob=bronze_res["output_path"],
            silver_dir=snap_dir / "silver",
            quarantine_dir=snap_dir / "quarantine",
        )
        grid_start = datetime(2024, 1, 1, 5, 0, 0, tzinfo=timezone.utc)
        grid_end = datetime(2024, 1, 17, 5, 0, 0, tzinfo=timezone.utc)
        build_gold_layer(
            con=con,
            silver_glob=cls_res["silver_path"],
            quarantine_glob=cls_res["quarantine_path"],
            gold_dir=snap_dir / "gold",
            snapshot_id=snapshot_id,
            grid_start_hour_utc=grid_start,
            grid_end_hour_utc=grid_end,
        )
        materialize_hourly_features_accelerated(
            con=con,
            silver_glob=cls_res["silver_path"],
            quarantine_glob=cls_res["quarantine_path"],
            out_path=snap_dir / "offline" / "offline_pit_features.parquet",
            snapshot_id=snapshot_id,
            data_origin_ts=grid_start,
            grid_start_hour_utc=grid_start,
            grid_end_hour_utc=grid_end,
        )
    finally:
        con.close()

    (warehouse_dir / "demo" / "latest.json").write_text(
        json.dumps({"snapshot_id": snapshot_id, "mode": "demo"}),
        encoding="utf-8",
    )
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    (artifacts_dir / "run_report_demo.json").write_text(
        json.dumps(
            {
                "pipeline": {
                    "publish_result": {
                        "parity": {"passed": True, "total_diff_cells": 0},
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    return warehouse_dir, artifacts_dir, reports_dir, snapshot_id


def test_compute_gini_and_path_leak_guard() -> None:
    assert compute_gini([]) == 0.0
    assert compute_gini([100.0]) == 0.0  # single-file layout artifact
    assert compute_gini([10.0, 10.0, 10.0]) == 0.0
    assert compute_gini([0.0, 0.0, 0.0, 100.0]) == pytest.approx(0.75, abs=1e-6)

    assert_no_absolute_path_leaks("artifacts/cost_strategy_tradeoffs.csv", "ok")
    with pytest.raises(ValueError, match="Local absolute path leak"):
        assert_no_absolute_path_leaks(r"D:\secret\path\file.parquet", "win")
    with pytest.raises(ValueError, match="Local absolute path leak"):
        assert_no_absolute_path_leaks("/Users/alice/repo/file.parquet", "mac")


def test_business_tradeoffs_pipeline_end_to_end(tmp_path: Path) -> None:
    warehouse_dir, artifacts_dir, reports_dir, snapshot_id = _build_synthetic_snapshot(tmp_path)

    result = run_business_tradeoffs_pipeline(
        warehouse_dir=warehouse_dir,
        artifacts_dir=artifacts_dir,
        reports_dir=reports_dir,
        mode="demo",
        benchmark_repeat=1,
    )
    assert result["snapshot_id"] == snapshot_id

    cost_csv = artifacts_dir / "cost_strategy_tradeoffs.csv"
    weekly_csv = artifacts_dir / "weekly_feature_availability_report.csv"
    md_report = reports_dir / "feature_ops_weekly_report.md"

    assert cost_csv.exists()
    assert weekly_csv.exists()
    assert md_report.exists()

    # Validate cost tradeoffs CSV structure & invariants
    with cost_csv.open("r", encoding="utf-8", newline="") as f:
        cost_rows = list(csv.DictReader(f))
        assert tuple(f.seek(0) or next(csv.reader(f))) == COST_TRADEOFF_FIELDNAMES

    by_strategy = {r["strategy"]: r for r in cost_rows}
    assert {
        "single_file_parquet",
        "month_partitioned_parquet",
        "date_partitioned_parquet",
        "full_quarter_recompute",
        "incremental_7d_slice",
        "incremental_1d_slice",
        "strict_pit_available_lt_event",
        "relaxed_pit_ignore_available_ts",
        "naive_quarter_start_truncation",
    }.issubset(by_strategy.keys())

    # Single-file layout artifact vs real zone skew
    assert float(by_strategy["single_file_parquet"]["file_size_gini"]) == 0.0
    assert float(by_strategy["single_file_parquet"]["zone_demand_gini"]) > 0.5
    assert int(by_strategy["date_partitioned_parquet"]["file_count"]) >= 16

    # All storage layouts match the exact same point-window row count
    assert (
        by_strategy["single_file_parquet"]["output_keys"]
        == by_strategy["month_partitioned_parquet"]["output_keys"]
        == by_strategy["date_partitioned_parquet"]["output_keys"]
    )

    # Incremental slice scans <= full recompute
    assert int(by_strategy["incremental_1d_slice"]["rows_scanned"]) <= int(
        by_strategy["full_quarter_recompute"]["rows_scanned"]
    )
    assert int(by_strategy["incremental_1d_slice"]["output_keys"]) < int(
        by_strategy["full_quarter_recompute"]["output_keys"]
    )

    # PIT strictness: strict has 0 drift; relaxed leaks cross-hour trips; naive truncation drops 2 NYE rows
    assert int(by_strategy["strict_pit_available_lt_event"]["drifted_feature_keys"]) == 0
    assert int(by_strategy["relaxed_pit_ignore_available_ts"]["leaked_or_oob_rows"]) > 0
    assert int(by_strategy["relaxed_pit_ignore_available_ts"]["drifted_feature_keys"]) > 0
    assert int(by_strategy["naive_quarter_start_truncation"]["leaked_or_oob_rows"]) == 2
    assert int(by_strategy["naive_quarter_start_truncation"]["drifted_feature_keys"]) > 0

    # Validate weekly availability CSV structure, conservation, and blank action columns
    with weekly_csv.open("r", encoding="utf-8", newline="") as f:
        weekly_rows = list(csv.DictReader(f))
        assert tuple(f.seek(0) or next(csv.reader(f))) == WEEKLY_REPORT_FIELDNAMES

    assert len(weekly_rows) >= 3  # >=2 in-window weeks + OUT_OF_QUARTER_OOB
    total_bronze = sum(int(r["bronze_rows"]) for r in weekly_rows)
    total_silver = sum(int(r["silver_rows"]) for r in weekly_rows)
    total_quar = sum(int(r["quarantine_rows"]) for r in weekly_rows)
    assert total_bronze == total_silver + total_quar == 16 * 12 + 2

    for r in weekly_rows:
        assert r["report_scope"] == REPORT_SCOPE_LABEL
        assert r["consumer_readiness"] in {"READY", "DEGRADED", "BLOCKED"}
        assert r["oncall_owner"] == ""
        assert r["incident_ticket_id"] == ""
        assert r["consumer_signoff"] == ""

    # Week 1 must be DEGRADED due to cold-start partial_window_7d_keys > 0
    assert weekly_rows[0]["consumer_readiness"] == "DEGRADED"
    assert int(weekly_rows[0]["partial_window_7d_keys"]) > 0
    # OOB row must be BLOCKED
    oob_rows = [r for r in weekly_rows if r["week_id"] == "OUT_OF_QUARTER_OOB"]
    assert len(oob_rows) == 1
    assert oob_rows[0]["consumer_readiness"] == "BLOCKED"
    assert int(oob_rows[0]["quarantine_rows"]) == 2

    # Validate Markdown report content and offline scope notice
    md_text = md_report.read_text(encoding="utf-8")
    assert "Offline Batch Sample" in md_text
    assert "does **not** represent a production SLA" in md_text
    assert_no_absolute_path_leaks(md_text, "md_report")
