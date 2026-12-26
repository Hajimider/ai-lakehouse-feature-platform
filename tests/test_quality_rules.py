"""Tests for all 8 DQ contracts (DQ01-DQ08): exact equality pass, strict breach fail, empty & unparseable schema."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from lake.contracts import PSI_BUCKETS, ZONE_MAX, ZONE_MIN
from lake.ingest.source import discover_source_files
from lake.quality.baseline import QualityBaseline
from lake.quality.rules import compute_psi_266, evaluate_dq_on_bronze
from lake.storage.layers import materialize_bronze
from tests.conftest import make_clean_batch_rows, write_trips_parquet


def _uniform_baseline(total_rows: int = 1000, days: float = 1.0) -> QualityBaseline:
    counts: dict[int, float] = {0: 0.0}
    per_z = total_rows / (ZONE_MAX - ZONE_MIN + 1)
    for z in range(ZONE_MIN, ZONE_MAX + 1):
        counts[z] = per_z
    return QualityBaseline(
        mode="demo",
        source="test_uniform",
        coverage_days=days,
        total_rows=total_rows,
        daily_avg_rows=total_rows / days,
        zone_counts=counts,
    )


def _eval_rows(
    tmp_path: Path,
    rows: list[dict[str, Any]],
    baseline: QualityBaseline | None = None,
    coverage_days: float = 1.0,
    extra_fields: list[pa.Field] | None = None,
):
    src = tmp_path / "src"
    write_trips_parquet(src / "month=2024-01" / "part.parquet", rows, extra_fields=extra_fields)
    disc = discover_source_files(src, mode="demo")
    con = duckdb.connect()
    try:
        b_stats = materialize_bronze(con, src, disc.files, "batch_dq", tmp_path / "bronze")
        return evaluate_dq_on_bronze(
            con=con,
            bronze_glob=b_stats["output_path"],
            discovery=disc,
            baseline=baseline or _uniform_baseline(len(rows) or 1000, coverage_days),
            coverage_days_override=coverage_days,
        )
    finally:
        con.close()


def _rule(report, rid: str):
    return next(r for r in report.rules if r.rule_id == rid)


def test_dq01_boundary_equality_and_breach(tmp_path: Path) -> None:
    # 1000 rows: 1 null = 0.001 (exact boundary -> PASS); 2 nulls = 0.002 (> 0.001 -> FAIL)
    rows_eq = make_clean_batch_rows(1000)
    rows_eq[0]["PULocationID"] = None
    rep_eq = _eval_rows(tmp_path / "eq", rows_eq)
    assert _rule(rep_eq, "DQ01").passed is True

    rows_fail = make_clean_batch_rows(1000)
    rows_fail[0]["PULocationID"] = None
    rows_fail[1]["tpep_dropoff_datetime"] = None
    rep_fail = _eval_rows(tmp_path / "fail", rows_fail)
    assert _rule(rep_fail, "DQ01").passed is False
    assert rep_fail.passed is False


def test_dq02_negative_fare_boundary_and_breach(tmp_path: Path) -> None:
    # 1000 rows: 50 neg = 0.05 (PASS); 51 neg = 0.051 (FAIL)
    rows_eq = make_clean_batch_rows(1000)
    for i in range(50):
        rows_eq[i]["fare_amount"] = -5.0
    assert _rule(_eval_rows(tmp_path / "eq", rows_eq), "DQ02").passed is True

    rows_fail = make_clean_batch_rows(1000)
    for i in range(51):
        rows_fail[i]["fare_amount"] = -5.0
    assert _rule(_eval_rows(tmp_path / "fail", rows_fail), "DQ02").passed is False


def test_dq03_over_24h_boundary_and_breach(tmp_path: Path) -> None:
    # 1000 rows: 5 over 24h = 0.005 (PASS); 6 over 24h = 0.006 (FAIL)
    rows_eq = make_clean_batch_rows(1000)
    for i in range(5):
        rows_eq[i]["tpep_dropoff_datetime"] = rows_eq[i]["tpep_pickup_datetime"] + timedelta(hours=25)
    assert _rule(_eval_rows(tmp_path / "eq", rows_eq), "DQ03").passed is True

    rows_fail = make_clean_batch_rows(1000)
    for i in range(6):
        rows_fail[i]["tpep_dropoff_datetime"] = rows_fail[i]["tpep_pickup_datetime"] + timedelta(hours=25)
    assert _rule(_eval_rows(tmp_path / "fail", rows_fail), "DQ03").passed is False


def test_dq04_daily_volume_boundary_and_breach(tmp_path: Path) -> None:
    base = _uniform_baseline(total_rows=1000, days=1.0)
    # 800 rows / 1 day = 0.80 exact -> PASS
    assert _rule(_eval_rows(tmp_path / "eq", make_clean_batch_rows(800), baseline=base), "DQ04").passed is True
    # 799 rows / 1 day = 0.799 -> FAIL
    assert _rule(_eval_rows(tmp_path / "fail", make_clean_batch_rows(799), baseline=base), "DQ04").passed is False


def test_dq05_unexpected_column_and_unparseable_file(tmp_path: Path) -> None:
    # Unexpected unapproved column fails DQ05
    rows = make_clean_batch_rows(100)
    for r in rows:
        r["rogue_col"] = 42
    rep_extra = _eval_rows(tmp_path / "extra", rows, extra_fields=[pa.field("rogue_col", pa.int64())])
    assert _rule(rep_extra, "DQ05").passed is False
    assert "rogue_col" in _rule(rep_extra, "DQ05").evidence["unexpected_columns"]

    # Unparseable/corrupt parquet blocks and marks column-dependent rules not_computable
    bad_dir = tmp_path / "corrupt"
    bad_dir.mkdir(parents=True)
    (bad_dir / "bad.parquet").write_bytes(b"NOT_A_PARQUET_FILE")
    disc = discover_source_files(bad_dir, mode="demo")
    con = duckdb.connect()
    try:
        rep_bad = evaluate_dq_on_bronze(con, None, disc, _uniform_baseline())
        assert rep_bad.passed is False
        assert _rule(rep_bad, "DQ05").passed is False
        assert _rule(rep_bad, "DQ01").status == "not_computable"
        assert _rule(rep_bad, "DQ08").status == "not_computable"
    finally:
        con.close()


def test_dq06_psi_and_dq07_top10_and_dq08_oob(tmp_path: Path) -> None:
    # Identical distributions -> PSI == 0.0
    base_counts = {b: 10.0 for b in range(PSI_BUCKETS)}
    psi0, _ = compute_psi_266(base_counts, base_counts)
    assert psi0 == pytest.approx(0.0, abs=1e-12)

    # DQ07: 750/1000 in top 10 = 0.75 (PASS); 751/1000 = 0.751 (FAIL)
    rows_75 = make_clean_batch_rows(1000)
    for i in range(750):
        rows_75[i]["PULocationID"] = (i % 10) + 1
    for i in range(750, 1000):
        rows_75[i]["PULocationID"] = 11 + (i % 255)
    assert _rule(_eval_rows(tmp_path / "t75", rows_75), "DQ07").passed is True

    rows_751 = list(dict(r) for r in rows_75)
    rows_751[750]["PULocationID"] = 1
    rep_751 = _eval_rows(tmp_path / "t751", rows_751)
    assert _rule(rep_751, "DQ07").passed is False
    # Also heavily shifted distribution fails DQ06 against uniform baseline
    assert _rule(rep_751, "DQ06").passed is False

    # DQ08: 1/1000 out-of-quarter = 0.001 (PASS); 2/1000 = 0.002 (FAIL)
    rows_o1 = make_clean_batch_rows(1000)
    rows_o1[0]["tpep_pickup_datetime"] = datetime(2024, 5, 1, 12, 0, 0)
    rows_o1[0]["tpep_dropoff_datetime"] = datetime(2024, 5, 1, 12, 15, 0)
    assert _rule(_eval_rows(tmp_path / "o1", rows_o1), "DQ08").passed is True

    rows_o2 = make_clean_batch_rows(1000)
    for idx in (0, 1):
        rows_o2[idx]["tpep_pickup_datetime"] = datetime(2024, 5, 1, 12, 0, 0)
        rows_o2[idx]["tpep_dropoff_datetime"] = datetime(2024, 5, 1, 12, 15, 0)
    assert _rule(_eval_rows(tmp_path / "o2", rows_o2), "DQ08").passed is False


def test_empty_batch_fails_immediately(tmp_path: Path) -> None:
    rep = _eval_rows(tmp_path / "empty", [])
    assert rep.passed is False
    assert rep.total_rows == 0
    assert _rule(rep, "DQ01").passed is False
