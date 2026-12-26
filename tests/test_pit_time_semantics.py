"""Hand-calculated Point-in-Time time-semantics tests: window bounds, delayed completion, DST, future invariance."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from lake.contracts import QUARTER_START_UTC, UTC
from lake.features.parity import run_parquet_parity_check
from lake.features.pit import (
    compute_hourly_features_independent_offline,
    materialize_hourly_features_accelerated,
    offline_asof_replay,
    recompute_affected_hours_for_correction,
)
from lake.ingest.source import discover_source_files
from lake.storage.layers import classify_bronze_to_silver_quarantine, materialize_bronze
from lake.time_utils import ny_wall_to_utc
from tests.conftest import write_trips_parquet


def test_ny_dst_conversion_nonexistent_and_ambiguous() -> None:
    # EST -> UTC+5
    dt, st = ny_wall_to_utc(datetime(2024, 1, 1, 0, 0, 0))
    assert st == "ok" and dt == datetime(2024, 1, 1, 5, 0, 0, tzinfo=UTC)

    # Spring-forward gap: 2024-03-10 02:30 NY does not exist
    dt_gap, st_gap = ny_wall_to_utc(datetime(2024, 3, 10, 2, 30, 0))
    assert st_gap == "nonexistent" and dt_gap is None

    # Post spring-forward EDT -> UTC+4
    dt_edt, st_edt = ny_wall_to_utc(datetime(2024, 3, 10, 3, 0, 0))
    assert st_edt == "ok" and dt_edt == datetime(2024, 3, 10, 7, 0, 0, tzinfo=UTC)

    # Fall-back fold: 2024-11-03 01:30 NY is ambiguous
    dt_amb, st_amb = ny_wall_to_utc(datetime(2024, 11, 3, 1, 30, 0))
    assert st_amb == "ambiguous" and dt_amb is None


def test_pit_window_boundaries_delayed_dropoff_and_future_invariance(tmp_path: Path) -> None:
    """Hand-verify exact [event_ts - W, event_ts) & available_ts < event_ts semantics and future invariance."""
    # Event query at 2024-02-01 05:00:00Z (= 2024-02-01 00:00:00 America/New_York, exact month boundary!)
    # 1h window in UTC: [2024-02-01 04:00:00Z, 2024-02-01 05:00:00Z)
    # In NY wall clock (EST = UTC-5): [2024-01-31 23:00:00, 2024-02-01 00:00:00)
    event_ts = datetime(2024, 2, 1, 5, 0, 0, tzinfo=UTC)

    base_rows = [
        # Row 1: exact window start (23:00:00 NY = 04:00:00Z), dropoff 23:10 -> INCLUDED in 1h!
        {
            "PULocationID": 10,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 0, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 31, 23, 10, 0, 0),
            "fare_amount": 10.0,
            "tip_amount": 2.0,
            "total_amount": 14.5,
        },
        # Row 2: 1us BEFORE 1h window start (22:59:59.999999 NY) -> EXCLUDED from 1h, INCLUDED in 24h!
        {
            "PULocationID": 10,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 22, 59, 59, 999999),
            "tpep_dropoff_datetime": datetime(2024, 1, 31, 23, 5, 0, 0),
            "fare_amount": 20.0,
            "tip_amount": 4.0,
            "total_amount": 26.5,
        },
        # Row 3: pickup in 1h window (23:50 NY), dropoff AFTER event_ts (00:05 Feb 1 NY) -> DELAYED, EXCLUDED!
        {
            "PULocationID": 10,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 50, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 2, 1, 0, 5, 0, 0),
            "fare_amount": 99.0,
            "tip_amount": 10.0,
            "total_amount": 111.5,
        },
        # Row 4: pickup at 23:55 NY, dropoff at EXACT event_ts (00:00:00 Feb 1 NY) -> available_ts == event_ts -> EXCLUDED!
        {
            "PULocationID": 10,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 55, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 2, 1, 0, 0, 0, 0),
            "fare_amount": 88.0,
            "tip_amount": 8.0,
            "total_amount": 98.5,
        },
        # Row 5: pickup at 23:59:59.999998 NY, dropoff 23:59:59.999999 NY -> INCLUDED in 1h!
        {
            "PULocationID": 10,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 59, 59, 999998),
            "tpep_dropoff_datetime": datetime(2024, 1, 31, 23, 59, 59, 999999),
            "fare_amount": 30.0,
            "tip_amount": 9.0,
            "total_amount": 41.5,
        },
        # Row 6: locatable anomaly (negative fare) in 1h window, completed at 23:20 -> counted in anomaly_ratio_1h!
        {
            "PULocationID": 10,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 15, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 31, 23, 20, 0, 0),
            "fare_amount": -15.0,
            "tip_amount": 0.0,
            "total_amount": -15.0,
        },
        # Row 7: another zone (zone 20) with 3 visible trips in 1h -> zone 10 has rank 264 (263 zones at 0, zone 10 at 2, zone 20 at 3)
        {
            "PULocationID": 20,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 10, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 31, 23, 20, 0, 0),
            "fare_amount": 10.0,
            "tip_amount": 1.0,
            "total_amount": 13.5,
        },
        {
            "PULocationID": 20,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 12, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 31, 23, 22, 0, 0),
            "fare_amount": 10.0,
            "tip_amount": 1.0,
            "total_amount": 13.5,
        },
        {
            "PULocationID": 20,
            "tpep_pickup_datetime": datetime(2024, 1, 31, 23, 14, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 31, 23, 24, 0, 0),
            "fare_amount": 10.0,
            "tip_amount": 1.0,
            "total_amount": 13.5,
        },
    ]

    def _run_pit(subdir: Path, rows: list[dict]):
        src = subdir / "src"
        write_trips_parquet(src / "month=2024-01" / "part.parquet", rows)
        disc = discover_source_files(src, mode="demo")
        con = duckdb.connect()
        try:
            b = materialize_bronze(con, src, disc.files, "b1", subdir / "bronze")
            c = classify_bronze_to_silver_quarantine(con, b["output_path"], subdir / "silver", subdir / "quarantine")
            reqs = [
                {"request_id": "r1", "pu_location_id": 10, "event_ts": event_ts},
                {"request_id": "r_empty", "pu_location_id": 99, "event_ts": event_ts},
            ]
            res = offline_asof_replay(con, c["silver_path"], c["quarantine_path"], reqs, QUARTER_START_UTC)

            # Also verify hourly accelerated vs independent offline match 100%!
            g_start = datetime(2024, 1, 31, 0, 0, 0, tzinfo=UTC)
            g_end = datetime(2024, 2, 1, 10, 0, 0, tzinfo=UTC)
            acc_p = subdir / "acc.parquet"
            ind_p = subdir / "ind.parquet"
            materialize_hourly_features_accelerated(con, c["silver_path"], c["quarantine_path"], acc_p, "snap_t", QUARTER_START_UTC, g_start, g_end)
            compute_hourly_features_independent_offline(con, c["silver_path"], c["quarantine_path"], ind_p, "snap_t", QUARTER_START_UTC, g_start, g_end)
            expected_n = 265 * (int((g_end - g_start).total_seconds() // 3600) + 1)
            parity = run_parquet_parity_check(con, ind_p, acc_p, expected_n, "snap_t")
            assert parity.zero_drift is True

            # Verify exact match between hourly accelerated row at event_ts and offline_asof_replay!
            acc_row = con.execute(
                f"""
                SELECT demand_1h, mean_fare_1h, mean_tip_rate_1h, anomaly_ratio_1h, heat_percentile_1h,
                       demand_24h, mean_fare_24h
                FROM read_parquet('{acc_p.resolve().as_posix()}')
                WHERE pu_location_id = 10 AND feature_hour = TIMESTAMPTZ '2024-02-01T05:00:00Z'
                """
            ).fetchone()
            return res, acc_row
        finally:
            con.close()

    res_before, acc_before = _run_pit(tmp_path / "before", base_rows)
    f10 = res_before[0]["features"]
    f99 = res_before[1]["features"]

    # Hand-calculated exact expectations for zone 10 at 2024-02-01T05:00:00Z:
    # Included in 1h: Row 1 (fare=10, tip=2, rate=0.2) + Row 5 (fare=30, tip=9, rate=0.3) -> demand=2, mean_fare=20.0, mean_tip_rate=0.25
    # Locatable anomaly in 1h: Row 6 -> anomaly_ratio = 1 / (2 + 1) = 1/3
    # Heat percentile: 263 zones have 0, zone 10 has 2 (rank=264 -> 263/264), zone 20 has 3 (rank=265 -> 1.0)
    assert f10["demand_1h"] == 2
    assert f10["mean_fare_1h"] == pytest.approx(20.0, abs=1e-12)
    assert f10["mean_tip_rate_1h"] == pytest.approx(0.25, abs=1e-12)
    assert f10["anomaly_ratio_1h"] == pytest.approx(1.0 / 3.0, abs=1e-12)
    assert f10["heat_percentile_1h"] == pytest.approx(263.0 / 264.0, abs=1e-12)

    # 24h includes Row 1, Row 2 (fare=20, tip=4), Row 5 -> demand=3, mean_fare=(10+20+30)/3=20.0
    assert f10["demand_24h"] == 3
    assert f10["mean_fare_24h"] == pytest.approx(20.0, abs=1e-12)

    # Empty zone 99: demand=0, means=None, heat_percentile=0.0, partial_window=False (Feb 1 > Jan 8)
    assert f99["demand_1h"] == 0
    assert f99["mean_fare_1h"] is None
    assert f99["mean_tip_rate_1h"] is None
    assert f99["anomaly_ratio_1h"] is None
    assert f99["heat_percentile_1h"] == pytest.approx(0.0, abs=1e-12)
    assert res_before[1]["partial_window"] is False

    # Accelerated hourly row matches exact microsecond replay!
    assert acc_before[0] == f10["demand_1h"]
    assert acc_before[1] == pytest.approx(f10["mean_fare_1h"], abs=1e-12)
    assert acc_before[2] == pytest.approx(f10["mean_tip_rate_1h"], abs=1e-12)
    assert acc_before[3] == pytest.approx(f10["anomaly_ratio_1h"], abs=1e-12)
    assert acc_before[4] == pytest.approx(f10["heat_percentile_1h"], abs=1e-12)
    assert acc_before[5] == f10["demand_24h"]

    # FUTURE INVARIANCE: append rows at exact event_ts and after event_ts -> earlier vector MUST NOT change!
    future_rows = list(base_rows) + [
        {
            "PULocationID": 10,
            "tpep_pickup_datetime": datetime(2024, 2, 1, 0, 0, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 2, 1, 0, 10, 0, 0),
            "fare_amount": 500.0,
            "tip_amount": 100.0,
            "total_amount": 602.5,
        },
        {
            "PULocationID": 99,
            "tpep_pickup_datetime": datetime(2024, 2, 1, 0, 0, 0, 1),
            "tpep_dropoff_datetime": datetime(2024, 2, 1, 0, 5, 0, 0),
            "fare_amount": 75.0,
            "tip_amount": 15.0,
            "total_amount": 92.5,
        },
    ]
    res_after, _ = _run_pit(tmp_path / "after", future_rows)
    assert res_after == res_before


def test_delayed_known_ingest_ts_and_correction_dirty_hours(tmp_path: Path) -> None:
    # Trip completes before event_ts, but known_ingest_ts is AFTER event_ts -> must be excluded!
    rows = [
        {
            "PULocationID": 50,
            "tpep_pickup_datetime": datetime(2024, 1, 10, 10, 0, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 10, 10, 15, 0),
            "fare_amount": 25.0,
            "tip_amount": 5.0,
            "total_amount": 32.5,
            "known_ingest_ts": datetime(2024, 1, 10, 17, 0, 0, tzinfo=UTC),  # 12:00 NY = 17:00Z
        }
    ]
    src = tmp_path / "src"
    write_trips_parquet(
        src / "month=2024-01" / "part.parquet",
        rows,
        extra_fields=[pa.field("known_ingest_ts", pa.timestamp("us", tz="UTC"))],
    )
    disc = discover_source_files(src, mode="demo")
    con = duckdb.connect()
    try:
        b = materialize_bronze(con, src, disc.files, "b_ing", tmp_path / "bronze")
        c = classify_bronze_to_silver_quarantine(con, b["output_path"], tmp_path / "silver", tmp_path / "quarantine")
        # Query at 16:00Z (11:00 NY): dropoff was 15:15Z, but known_ingest_ts is 17:00Z -> NOT visible!
        r_before = offline_asof_replay(
            con,
            c["silver_path"],
            c["quarantine_path"],
            [{"request_id": "pre", "pu_location_id": 50, "event_ts": datetime(2024, 1, 10, 16, 0, 0, tzinfo=UTC)}],
            QUARTER_START_UTC,
        )
        assert r_before[0]["features"]["demand_1h"] == 0
        # Query at 18:00Z: known_ingest_ts (17:00Z) < 18:00Z -> visible in 24h!
        r_after = offline_asof_replay(
            con,
            c["silver_path"],
            c["quarantine_path"],
            [{"request_id": "post", "pu_location_id": 50, "event_ts": datetime(2024, 1, 10, 18, 0, 0, tzinfo=UTC)}],
            QUARTER_START_UTC,
        )
        assert r_after[0]["features"]["demand_24h"] == 1
    finally:
        con.close()

    # Late correction tracks both old and new zone/hour + 168 heat_percentile hours
    old_t = datetime(2024, 2, 10, 10, 15, 0, tzinfo=UTC)
    new_t = datetime(2024, 2, 10, 12, 30, 0, tzinfo=UTC)
    dirty = recompute_affected_hours_for_correction([(10, old_t)], [(20, new_t)])
    assert (10, datetime(2024, 2, 10, 10, 0, 0, tzinfo=UTC)) in dirty["dirty_gold_zone_hours"]
    assert (20, datetime(2024, 2, 10, 12, 0, 0, tzinfo=UTC)) in dirty["dirty_gold_zone_hours"]
    assert dirty["dirty_feature_zones"] == [10, 20]
    assert len(dirty["dirty_heat_percentile_hours"]) == 170  # union of [11..178] and [13..180]


def test_pre_quarter_locatable_anomalies_three_way_parity(tmp_path: Path) -> None:
    """Regression test for real NYC TLC Q1 2024 boundary: pre-quarter locatable anomalies
    in [g_start - 168h, g_start) and buckets expiring at g_start - 1h must produce exact
    3-way agreement across independent offline, accelerated online, and microsecond AS-OF replay.
    """
    rows = [
        # 1) Pre-quarter anomaly 2 min before quarter start (2023-12-31 23:58 NY = 2024-01-01 04:58Z):
        #    visible at 05:00Z in 1h, 24h, 7d!
        {
            "PULocationID": 68,
            "tpep_pickup_datetime": datetime(2023, 12, 31, 23, 58, 0),
            "tpep_dropoff_datetime": datetime(2023, 12, 31, 23, 59, 0),
            "fare_amount": 15.0,
            "tip_amount": 2.0,
            "total_amount": 19.5,
        },
        # 2) Pre-quarter anomaly whose 1h window expires RIGHT before g_start (22:30 NY = 03:30Z):
        #    active in 1h at 04:00Z (< g_start), MUST NOT emit unmatched -delta at 05:00Z;
        #    still active in 24h & 7d at 05:00Z!
        {
            "PULocationID": 68,
            "tpep_pickup_datetime": datetime(2023, 12, 31, 22, 30, 0),
            "tpep_dropoff_datetime": datetime(2023, 12, 31, 22, 45, 0),
            "fare_amount": 12.0,
            "tip_amount": 0.0,
            "total_amount": 14.5,
        },
        # 3) Pre-quarter delayed anomaly (pickup 23:30 NY = 04:30Z, dropoff 01:30 NY = 06:30Z):
        #    in-flight at 05:00Z and 06:00Z, becomes visible at 07:00Z in 24h & 7d!
        {
            "PULocationID": 90,
            "tpep_pickup_datetime": datetime(2023, 12, 31, 23, 30, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 1, 1, 30, 0),
            "fare_amount": 40.0,
            "tip_amount": 5.0,
            "total_amount": 47.5,
        },
        # 4) Clean in-quarter trip in zone 68 at 00:10 NY (05:10Z) -> visible from 06:00Z onward
        {
            "PULocationID": 68,
            "tpep_pickup_datetime": datetime(2024, 1, 1, 0, 10, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 1, 0, 20, 0),
            "fare_amount": 20.0,
            "tip_amount": 4.0,
            "total_amount": 26.5,
        },
    ]

    src = tmp_path / "src"
    write_trips_parquet(src / "month=2024-01" / "part.parquet", rows)
    disc = discover_source_files(src, mode="demo")
    con = duckdb.connect()
    try:
        b = materialize_bronze(con, src, disc.files, "b_preq", tmp_path / "bronze")
        c = classify_bronze_to_silver_quarantine(con, b["output_path"], tmp_path / "silver", tmp_path / "quarantine")
        assert c["silver_rows"] == 1
        assert c["quarantine_rows"] == 3

        g_start = QUARTER_START_UTC  # 2024-01-01T05:00:00Z
        g_end = datetime(2024, 1, 2, 10, 0, 0, tzinfo=UTC)
        acc_p = tmp_path / "acc.parquet"
        ind_p = tmp_path / "ind.parquet"
        materialize_hourly_features_accelerated(con, c["silver_path"], c["quarantine_path"], acc_p, "snap_pq", QUARTER_START_UTC, g_start, g_end)
        compute_hourly_features_independent_offline(con, c["silver_path"], c["quarantine_path"], ind_p, "snap_pq", QUARTER_START_UTC, g_start, g_end)

        expected_n = 265 * (int((g_end - g_start).total_seconds() // 3600) + 1)
        parity = run_parquet_parity_check(con, ind_p, acc_p, expected_n, "snap_pq")
        assert parity.zero_drift is True
        assert parity.total_diff_cells == 0

        # Hand-check & 3-way compare against offline_asof_replay at 05:00Z, 06:00Z, 07:00Z
        reqs = [
            {"request_id": "z68_05", "pu_location_id": 68, "event_ts": datetime(2024, 1, 1, 5, 0, tzinfo=UTC)},
            {"request_id": "z68_06", "pu_location_id": 68, "event_ts": datetime(2024, 1, 1, 6, 0, tzinfo=UTC)},
            {"request_id": "z90_06", "pu_location_id": 90, "event_ts": datetime(2024, 1, 1, 6, 0, tzinfo=UTC)},
            {"request_id": "z90_07", "pu_location_id": 90, "event_ts": datetime(2024, 1, 1, 7, 0, tzinfo=UTC)},
        ]
        replayed = offline_asof_replay(con, c["silver_path"], c["quarantine_path"], reqs, QUARTER_START_UTC)

        # Zone 68 at 05:00Z: 0 silver, 1 anomaly in 1h (row 1), 2 anomalies in 24h/7d (rows 1 & 2) -> ratio=1.0
        assert replayed[0]["features"]["anomaly_ratio_1h"] == pytest.approx(1.0, abs=1e-12)
        assert replayed[0]["features"]["anomaly_ratio_24h"] == pytest.approx(1.0, abs=1e-12)
        # Zone 68 at 06:00Z: 1 silver (row 4), 0 anomalies in 1h (ratio=0.0), 2 anomalies in 24h (ratio=2/3)
        assert replayed[1]["features"]["anomaly_ratio_1h"] == pytest.approx(0.0, abs=1e-12)
        assert replayed[1]["features"]["anomaly_ratio_24h"] == pytest.approx(2.0 / 3.0, abs=1e-12)
        # Zone 90 at 06:00Z: delayed row 3 still in-flight (dropoff 06:30Z) -> None
        assert replayed[2]["features"]["anomaly_ratio_24h"] is None
        # Zone 90 at 07:00Z: delayed row 3 now visible -> ratio=1.0 in 24h & 7d, None in 1h
        assert replayed[3]["features"]["anomaly_ratio_1h"] is None
        assert replayed[3]["features"]["anomaly_ratio_24h"] == pytest.approx(1.0, abs=1e-12)
        assert replayed[3]["features"]["anomaly_ratio_7d"] == pytest.approx(1.0, abs=1e-12)

        for req, rep_item in zip(reqs, replayed, strict=True):
            row = con.execute(
                f"""
                SELECT anomaly_ratio_1h, anomaly_ratio_24h, anomaly_ratio_7d
                FROM read_parquet('{ind_p.resolve().as_posix()}')
                WHERE pu_location_id = ? AND feature_hour = ?
                """,
                [req["pu_location_id"], req["event_ts"]],
            ).fetchone()
            assert row is not None
            for col_name, val in zip(("anomaly_ratio_1h", "anomaly_ratio_24h", "anomaly_ratio_7d"), row, strict=True):
                expected_val = rep_item["features"][col_name]
                if expected_val is None:
                    assert val is None
                else:
                    assert val == pytest.approx(expected_val, abs=1e-12)
    finally:
        con.close()
