"""100% FULL OUTER JOIN Offline-vs-Online Parity verification gate."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from lake.contracts import (
    FLOAT_FEATURE_COLUMNS,
    INTEGER_FEATURE_COLUMNS,
    PARITY_MAX_ABS_ERR,
    PARTIAL_WINDOW_COLUMNS,
)
from lake.time_utils import format_utc_iso


@dataclass
class ColumnParityStat:
    column: str
    compared_count: int
    max_abs_err: float
    diff_count: int
    null_diff_count: int
    first_diff_key: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ParityReport:
    passed: bool
    zero_drift: bool
    expected_grid_size: int
    offline_rows: int
    online_rows: int
    matched_keys: int
    missing_keys: int
    extra_keys: int
    duplicate_offline_keys: int
    duplicate_online_keys: int
    snapshot_mismatches: int
    coverage: float
    global_max_abs_err: float
    total_diff_cells: int
    column_stats: list[ColumnParityStat] = field(default_factory=list)
    first_missing_key: dict[str, Any] | None = None
    first_extra_key: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "zero_drift": self.zero_drift,
            "expected_grid_size": self.expected_grid_size,
            "offline_rows": self.offline_rows,
            "online_rows": self.online_rows,
            "matched_keys": self.matched_keys,
            "missing_keys": self.missing_keys,
            "extra_keys": self.extra_keys,
            "duplicate_offline_keys": self.duplicate_offline_keys,
            "duplicate_online_keys": self.duplicate_online_keys,
            "snapshot_mismatches": self.snapshot_mismatches,
            "coverage": self.coverage,
            "global_max_abs_err": self.global_max_abs_err,
            "total_diff_cells": self.total_diff_cells,
            "first_missing_key": self.first_missing_key,
            "first_extra_key": self.first_extra_key,
            "column_stats": [c.to_dict() for c in self.column_stats],
        }


def _sql_quote(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"


def run_parquet_parity_check(
    con: duckdb.DuckDBPyConnection,
    offline_parquet: Path,
    online_parquet: Path,
    expected_grid_size: int,
    expected_snapshot_id: str,
    tol: float = PARITY_MAX_ABS_ERR,
) -> ParityReport:
    """Execute 100% FULL OUTER JOIN parity check between independent offline and online tables."""
    con.execute("SET TimeZone='UTC'")
    off_expr = _sql_quote(offline_parquet)
    on_expr = _sql_quote(online_parquet)

    con.execute(f"CREATE OR REPLACE TEMP VIEW _p_off AS SELECT * FROM read_parquet({off_expr})")
    con.execute(f"CREATE OR REPLACE TEMP VIEW _p_on AS SELECT * FROM read_parquet({on_expr})")

    return _run_parity_on_views(con, "_p_off", "_p_on", expected_grid_size, expected_snapshot_id, tol)


def _run_parity_on_views(
    con: duckdb.DuckDBPyConnection,
    off_view: str,
    on_view: str,
    expected_grid_size: int,
    expected_snapshot_id: str,
    tol: float = PARITY_MAX_ABS_ERR,
) -> ParityReport:
    counts = con.execute(
        f"""
        SELECT
            (SELECT COUNT(*) FROM {off_view}) AS off_rows,
            (SELECT COUNT(*) FROM (SELECT pu_location_id, feature_hour FROM {off_view} GROUP BY 1, 2 HAVING COUNT(*) > 1)) AS dup_off,
            (SELECT COUNT(*) FROM {on_view}) AS on_rows,
            (SELECT COUNT(*) FROM (SELECT pu_location_id, feature_hour FROM {on_view} GROUP BY 1, 2 HAVING COUNT(*) > 1)) AS dup_on
        """
    ).fetchone()
    assert counts is not None
    off_rows, dup_off, on_rows, dup_on = [int(x) for x in counts]

    join_summary = con.execute(
        f"""
        WITH joined AS (
            SELECT
                COALESCE(o.pu_location_id, n.pu_location_id) AS pu_location_id,
                COALESCE(o.feature_hour, n.feature_hour) AS feature_hour,
                (o.pu_location_id IS NOT NULL AND n.pu_location_id IS NOT NULL) AS matched,
                (o.pu_location_id IS NOT NULL AND n.pu_location_id IS NULL) AS missing_in_online,
                (o.pu_location_id IS NULL AND n.pu_location_id IS NOT NULL) AS extra_in_online,
                (o.snapshot_id IS DISTINCT FROM '{expected_snapshot_id}' OR n.snapshot_id IS DISTINCT FROM '{expected_snapshot_id}') AS snap_mismatch
            FROM {off_view} o
            FULL OUTER JOIN {on_view} n
              ON o.pu_location_id = n.pu_location_id AND o.feature_hour = n.feature_hour
        )
        SELECT
            COUNT(*) FILTER (WHERE matched)::BIGINT,
            COUNT(*) FILTER (WHERE missing_in_online)::BIGINT,
            COUNT(*) FILTER (WHERE extra_in_online)::BIGINT,
            COUNT(*) FILTER (WHERE matched AND snap_mismatch)::BIGINT
        FROM joined
        """
    ).fetchone()
    assert join_summary is not None
    matched_keys, missing_keys, extra_keys, snap_mismatches = [int(x) for x in join_summary]

    first_missing: dict[str, Any] | None = None
    if missing_keys > 0:
        row = con.execute(
            f"""
            SELECT o.pu_location_id, o.feature_hour
            FROM {off_view} o
            LEFT JOIN {on_view} n ON o.pu_location_id = n.pu_location_id AND o.feature_hour = n.feature_hour
            WHERE n.pu_location_id IS NULL
            ORDER BY o.pu_location_id, o.feature_hour LIMIT 1
            """
        ).fetchone()
        if row:
            first_missing = {"pu_location_id": int(row[0]), "feature_hour": format_utc_iso(row[1])}

    first_extra: dict[str, Any] | None = None
    if extra_keys > 0:
        row = con.execute(
            f"""
            SELECT n.pu_location_id, n.feature_hour
            FROM {on_view} n
            LEFT JOIN {off_view} o ON o.pu_location_id = n.pu_location_id AND o.feature_hour = n.feature_hour
            WHERE o.pu_location_id IS NULL
            ORDER BY n.pu_location_id, n.feature_hour LIMIT 1
            """
        ).fetchone()
        if row:
            first_extra = {"pu_location_id": int(row[0]), "feature_hour": format_utc_iso(row[1])}

    # Single vectorized scan computing exact column-by-column parity across all 19 columns!
    exact_cols = list(INTEGER_FEATURE_COLUMNS) + list(PARTIAL_WINDOW_COLUMNS) + ["data_origin_ts"]
    float_cols = list(FLOAT_FEATURE_COLUMNS)

    select_parts: list[str] = []
    for col in exact_cols:
        select_parts.append(
            f"COUNT(*) FILTER (WHERE (o.{col} IS NULL) != (n.{col} IS NULL))::BIGINT AS {col}__null_diff"
        )
        select_parts.append(
            f"COUNT(*) FILTER (WHERE o.{col} IS DISTINCT FROM n.{col})::BIGINT AS {col}__diff"
        )
    for col in float_cols:
        select_parts.append(
            f"COUNT(*) FILTER (WHERE (o.{col} IS NULL) != (n.{col} IS NULL))::BIGINT AS {col}__null_diff"
        )
        select_parts.append(
            f"COUNT(*) FILTER (WHERE (o.{col} IS NOT NULL AND (isnan(o.{col}) OR isinf(o.{col}))) "
            f"OR (n.{col} IS NOT NULL AND (isnan(n.{col}) OR isinf(n.{col}))) "
            f"OR ((o.{col} IS NULL) != (n.{col} IS NULL)) "
            f"OR (o.{col} IS NOT NULL AND n.{col} IS NOT NULL AND ABS(o.{col} - n.{col}) > {tol}))::BIGINT AS {col}__diff"
        )
        select_parts.append(
            f"COALESCE(MAX(CASE WHEN o.{col} IS NOT NULL AND n.{col} IS NOT NULL AND NOT isnan(o.{col}) AND NOT isnan(n.{col}) "
            f"THEN ABS(o.{col} - n.{col}) ELSE 0.0 END), 0.0)::DOUBLE AS {col}__max_err"
        )

    agg_row = con.execute(
        f"""
        SELECT {", ".join(select_parts)}
        FROM {off_view} o
        INNER JOIN {on_view} n
          ON o.pu_location_id = n.pu_location_id AND o.feature_hour = n.feature_hour
        """
    ).fetchone()
    assert agg_row is not None

    col_stats: list[ColumnParityStat] = []
    idx = 0
    for col in exact_cols:
        null_diff = int(agg_row[idx])
        diff = int(agg_row[idx + 1])
        idx += 2
        first_key = None
        if diff > 0:
            fk = con.execute(
                f"""
                SELECT o.pu_location_id, o.feature_hour
                FROM {off_view} o INNER JOIN {on_view} n
                  ON o.pu_location_id = n.pu_location_id AND o.feature_hour = n.feature_hour
                WHERE o.{col} IS DISTINCT FROM n.{col}
                ORDER BY o.pu_location_id, o.feature_hour LIMIT 1
                """
            ).fetchone()
            if fk:
                first_key = {"pu_location_id": int(fk[0]), "feature_hour": format_utc_iso(fk[1])}
        col_stats.append(
            ColumnParityStat(
                column=col,
                compared_count=matched_keys,
                max_abs_err=0.0 if diff == 0 else 1.0,
                diff_count=diff,
                null_diff_count=null_diff,
                first_diff_key=first_key,
            )
        )

    for col in float_cols:
        null_diff = int(agg_row[idx])
        diff = int(agg_row[idx + 1])
        max_err = float(agg_row[idx + 2])
        idx += 3
        first_key = None
        if diff > 0:
            fk = con.execute(
                f"""
                SELECT o.pu_location_id, o.feature_hour
                FROM {off_view} o INNER JOIN {on_view} n
                  ON o.pu_location_id = n.pu_location_id AND o.feature_hour = n.feature_hour
                WHERE (o.{col} IS NULL) != (n.{col} IS NULL)
                   OR (o.{col} IS NOT NULL AND n.{col} IS NOT NULL AND ABS(o.{col} - n.{col}) > {tol})
                ORDER BY o.pu_location_id, o.feature_hour LIMIT 1
                """
            ).fetchone()
            if fk:
                first_key = {"pu_location_id": int(fk[0]), "feature_hour": format_utc_iso(fk[1])}
        col_stats.append(
            ColumnParityStat(
                column=col,
                compared_count=matched_keys,
                max_abs_err=max_err,
                diff_count=diff,
                null_diff_count=null_diff,
                first_diff_key=first_key,
            )
        )

    global_max_err = max((c.max_abs_err for c in col_stats), default=0.0)
    total_diff_cells = sum(c.diff_count for c in col_stats)
    coverage = (matched_keys / expected_grid_size) if expected_grid_size > 0 else 0.0

    passed = (
        off_rows > 0
        and on_rows > 0
        and off_rows == expected_grid_size
        and on_rows == expected_grid_size
        and matched_keys == expected_grid_size
        and missing_keys == 0
        and extra_keys == 0
        and dup_off == 0
        and dup_on == 0
        and snap_mismatches == 0
        and total_diff_cells == 0
        and global_max_err <= tol
    )
    zero_drift = bool(passed and coverage == 1.0)

    return ParityReport(
        passed=passed,
        zero_drift=zero_drift,
        expected_grid_size=expected_grid_size,
        offline_rows=off_rows,
        online_rows=on_rows,
        matched_keys=matched_keys,
        missing_keys=missing_keys,
        extra_keys=extra_keys,
        duplicate_offline_keys=dup_off,
        duplicate_online_keys=dup_on,
        snapshot_mismatches=snap_mismatches,
        coverage=coverage,
        global_max_abs_err=global_max_err,
        total_diff_cells=total_diff_cells,
        column_stats=col_stats,
        first_missing_key=first_missing,
        first_extra_key=first_extra,
    )
