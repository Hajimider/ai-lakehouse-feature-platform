"""Online Feature Store implementations: PostgreSQL 18 (production) & LocalFile (fallback/unit test)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
from abc import ABC, abstractmethod
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import psycopg2
import psycopg2.extras
import psycopg2.pool
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from lake.config import Settings
from lake.contracts import (
    FEATURE_COLUMNS,
    FLOAT_FEATURE_COLUMNS,
    INTEGER_FEATURE_COLUMNS,
    PARITY_MAX_ABS_ERR,
    PARTIAL_WINDOW_COLUMNS,
    UTC,
)
from lake.features.parity import ParityReport, run_parquet_parity_check
from lake.time_utils import floor_utc_hour, format_utc_iso


class ConcurrencyConflictError(RuntimeError):
    """Raised when fs.release_head generation or parent snapshot changed concurrently."""


class PreCommitInjectedError(RuntimeError):
    """Raised intentionally after UPSERT and before COMMIT to verify transactional rollback."""


ONLINE_SELECT_COLS = (
    ["pu_location_id", "feature_hour"]
    + list(FEATURE_COLUMNS)
    + list(PARTIAL_WINDOW_COLUMNS)
    + ["data_origin_ts", "snapshot_id"]
)

_FEAT_COL_SPECS: tuple[tuple[str, bool], ...] = tuple(
    (col, col in INTEGER_FEATURE_COLUMNS) for col in FEATURE_COLUMNS
)
_NUM_FEATURES = len(FEATURE_COLUMNS)


class _AutocommitThreadedPool(psycopg2.pool.ThreadedConnectionPool):
    """Read-only connection pool running in autocommit mode (1 round-trip per SELECT)."""

    def _connect(self, key: Any = None) -> psycopg2.extensions.connection:
        conn = super()._connect(key=key)
        conn.autocommit = True
        return conn

_SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_schema_name(schema: str) -> str:
    if not _SCHEMA_NAME_RE.match(schema):
        raise ValueError(f"Invalid PostgreSQL schema name: {schema!r}")
    return schema


def _utc_now_iso() -> str:
    return format_utc_iso(datetime.now(UTC))


class FeatureStore(ABC):
    """Unified transactional feature store & metadata repository interface."""

    @abstractmethod
    def migrate(self, sql_file: Path) -> None: ...

    @abstractmethod
    def health_check(self) -> dict[str, Any]: ...

    @abstractmethod
    def get_release_head(self) -> dict[str, Any] | None: ...

    @abstractmethod
    def get_snapshot(self, snapshot_id: str) -> dict[str, Any] | None: ...

    @abstractmethod
    def publish_snapshot_atomic(
        self,
        *,
        mode: str,
        snapshot_id: str,
        parent_snapshot_id: str | None,
        expected_generation: int | None,
        batch_id: str,
        manifest_sha256: str,
        rule_version: str,
        event_start_ts: str | None,
        event_end_ts: str | None,
        offline_parquet: Path,
        online_candidate_parquet: Path,
        expected_grid_size: int,
        snapshot_metadata: dict[str, Any],
        inject_pre_commit_error: bool = False,
    ) -> dict[str, Any]: ...

    @abstractmethod
    def rollback_to_snapshot(
        self,
        target_snapshot_id: str | None,
        expected_generation: int | None,
        reason: str,
        run_id: str,
        batch_id: str,
        rule_version: str,
        restore_parquet: Path | None = None,
        expected_grid_size: int | None = None,
    ) -> dict[str, Any]: ...

    @abstractmethod
    def record_lineage_attempts(self, records: list[dict[str, Any]]) -> None: ...

    @abstractmethod
    def record_dq_audit(self, records: list[dict[str, Any]]) -> None: ...

    @abstractmethod
    def fetch_online_batch(
        self,
        requests: list[dict[str, Any]],
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]: ...

    @abstractmethod
    def list_snapshots(
        self,
        limit: int = 20,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    @abstractmethod
    def get_lineage_runs(self, snapshot_id: str | None = None) -> list[dict[str, Any]]: ...

    @abstractmethod
    def get_dq_audit_logs(self, snapshot_id: str | None = None, limit: int = 200) -> list[dict[str, Any]]: ...

    @abstractmethod
    def compute_online_fingerprints(self) -> dict[str, Any]: ...

    @abstractmethod
    def count_rows_for_snapshot(self, snapshot_id: str) -> int: ...

    @abstractmethod
    def sample_valid_keys(self, limit: int = 1000, seed: int = 2026) -> list[tuple[int, datetime]]: ...

    def close(self) -> None:
        return None


class PostgresFeatureStore(FeatureStore):
    """PostgreSQL 18 feature store using COPY + staging ON CONFLICT + O(1) release_head."""

    def __init__(
        self,
        dsn: str,
        schema: str = "fs",
        readonly_dsn: str | None = None,
        minconn: int = 2,
        maxconn: int = 16,
    ) -> None:
        self.dsn = dsn
        self.readonly_dsn = readonly_dsn or dsn
        self.schema = _validate_schema_name(schema)
        self._pool: psycopg2.pool.ThreadedConnectionPool | None = None
        self._minconn = minconn
        self._maxconn = maxconn
        self._pool_lock = threading.Lock()
        feat_cols_sql = ", ".join(f"f.{c}" for c in FEATURE_COLUMNS)
        pw_cols_sql = ", ".join(f"f.{c}" for c in PARTIAL_WINDOW_COLUMNS)
        head_tbl = self._t("release_head")
        zof_tbl = self._t("zone_online_features")
        self._sql_fetch_single = f"""
            SELECT
                h.mode,
                h.current_snapshot,
                h.generation,
                h.updated_at,
                (f.pu_location_id IS NOT NULL) AS hit,
                {feat_cols_sql},
                {pw_cols_sql},
                f.data_origin_ts,
                f.snapshot_id
            FROM {head_tbl} h
            LEFT JOIN {zof_tbl} f
              ON f.pu_location_id = %s
             AND f.feature_hour = %s
             AND f.snapshot_id = h.current_snapshot
            WHERE h.singleton_id = 1
        """
        self._sql_fetch_batch = f"""
            WITH head AS (
                SELECT mode, current_snapshot, generation, updated_at
                FROM {head_tbl}
                WHERE singleton_id = 1
            ),
            reqs AS (
                SELECT * FROM UNNEST(%s::int[], %s::int[], %s::timestamptz[])
                AS r(ord, pu_location_id, feature_hour)
            )
            SELECT
                h.mode,
                h.current_snapshot,
                h.generation,
                h.updated_at,
                r.ord,
                (f.pu_location_id IS NOT NULL) AS hit,
                {feat_cols_sql},
                {pw_cols_sql},
                f.data_origin_ts,
                f.snapshot_id
            FROM head h
            CROSS JOIN reqs r
            LEFT JOIN {zof_tbl} f
              ON f.pu_location_id = r.pu_location_id
             AND f.feature_hour = r.feature_hour
             AND f.snapshot_id = h.current_snapshot
            ORDER BY r.ord ASC
        """

    def _get_pool(self) -> psycopg2.pool.ThreadedConnectionPool:
        if self._pool is None:
            with self._pool_lock:
                if self._pool is None:
                    self._pool = _AutocommitThreadedPool(
                        self._minconn,
                        self._maxconn,
                        self.readonly_dsn,
                    )
        return self._pool

    def close(self) -> None:
        if self._pool is not None:
            self._pool.closeall()
            self._pool = None

    def _connect_write(self) -> psycopg2.extensions.connection:
        conn = psycopg2.connect(self.dsn)
        conn.autocommit = False
        return conn

    def _t(self, name: str) -> str:
        return f"{self.schema}.{name}"

    def migrate(self, sql_file: Path) -> None:
        raw_sql = sql_file.read_text(encoding="utf-8")
        if self.schema != "fs":
            raw_sql = re.sub(r"\bfs\b", self.schema, raw_sql)
        conn = self._connect_write()
        try:
            with conn.cursor() as cur:
                cur.execute(raw_sql)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def health_check(self) -> dict[str, Any]:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT mode, current_snapshot, generation, updated_at FROM {self._t('release_head')} WHERE singleton_id = 1"
                )
                row = cur.fetchone()
            head = (
                {
                    "mode": row[0],
                    "current_snapshot": row[1],
                    "generation": int(row[2]),
                    "updated_at": format_utc_iso(row[3]),
                }
                if row
                else None
            )
            return {"db_ok": True, "backend": "postgresql", "release_head": head}
        except Exception as exc:  # noqa: BLE001
            if not conn.autocommit:
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    pass
            return {"db_ok": False, "backend": "postgresql", "error": type(exc).__name__, "release_head": None}
        finally:
            pool.putconn(conn)

    def get_release_head(self) -> dict[str, Any] | None:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT mode, current_snapshot, generation, updated_at FROM {self._t('release_head')} WHERE singleton_id = 1"
                )
                row = cur.fetchone()
            if not row:
                return None
            return {
                "mode": row[0],
                "current_snapshot": row[1],
                "generation": int(row[2]),
                "updated_at": format_utc_iso(row[3]),
            }
        finally:
            pool.putconn(conn)

    def get_snapshot(self, snapshot_id: str) -> dict[str, Any] | None:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT snapshot_id, mode, parent_snapshot_id, batch_id, manifest_sha256,
                           rule_version, event_start_ts, event_end_ts, coverage_zone_hours,
                           status, published_at, metadata
                    FROM {self._t('feature_snapshots')}
                    WHERE snapshot_id = %s
                    """,
                    (snapshot_id,),
                )
                r = cur.fetchone()
            if not r:
                return None
            return {
                "snapshot_id": r[0],
                "mode": r[1],
                "parent_snapshot_id": r[2],
                "batch_id": r[3],
                "manifest_sha256": r[4],
                "rule_version": r[5],
                "event_start_ts": format_utc_iso(r[6]) if r[6] else None,
                "event_end_ts": format_utc_iso(r[7]) if r[7] else None,
                "coverage_zone_hours": int(r[8]),
                "status": r[9],
                "published_at": format_utc_iso(r[10]),
                "metadata": r[11] or {},
            }
        finally:
            pool.putconn(conn)

    def _copy_parquet_to_temp_table(
        self,
        cur: psycopg2.extensions.cursor,
        parquet_path: Path,
        temp_table: str,
    ) -> int:
        cur.execute(
            f"""
            CREATE TEMP TABLE {temp_table} (
                pu_location_id INTEGER NOT NULL,
                feature_hour TIMESTAMPTZ NOT NULL,
                demand_1h BIGINT NOT NULL,
                mean_fare_1h DOUBLE PRECISION,
                mean_tip_rate_1h DOUBLE PRECISION,
                anomaly_ratio_1h DOUBLE PRECISION,
                heat_percentile_1h DOUBLE PRECISION NOT NULL,
                demand_24h BIGINT NOT NULL,
                mean_fare_24h DOUBLE PRECISION,
                mean_tip_rate_24h DOUBLE PRECISION,
                anomaly_ratio_24h DOUBLE PRECISION,
                heat_percentile_24h DOUBLE PRECISION NOT NULL,
                demand_7d BIGINT NOT NULL,
                mean_fare_7d DOUBLE PRECISION,
                mean_tip_rate_7d DOUBLE PRECISION,
                anomaly_ratio_7d DOUBLE PRECISION,
                heat_percentile_7d DOUBLE PRECISION NOT NULL,
                partial_window_1h BOOLEAN NOT NULL,
                partial_window_24h BOOLEAN NOT NULL,
                partial_window_7d BOOLEAN NOT NULL,
                data_origin_ts TIMESTAMPTZ NOT NULL,
                snapshot_id TEXT NOT NULL
            ) ON COMMIT DROP
            """
        )

        col_list = ", ".join(ONLINE_SELECT_COLS)
        p_sql = "'" + parquet_path.resolve().as_posix().replace("'", "''") + "'"
        with tempfile.TemporaryDirectory(prefix="lake_pg_copy_") as tmpdir:
            csv_path = Path(tmpdir) / f"{temp_table}.csv"
            c_sql = "'" + csv_path.resolve().as_posix().replace("'", "''") + "'"
            con = duckdb.connect()
            try:
                con.execute("SET TimeZone='UTC'")
                con.execute(
                    f"COPY (SELECT {col_list} FROM read_parquet({p_sql})) "
                    f"TO {c_sql} (FORMAT CSV, HEADER FALSE, NULL '')"
                )
            finally:
                con.close()

            with csv_path.open("rb") as fh:
                cur.copy_expert(
                    f"COPY {temp_table} ({col_list}) FROM STDIN WITH (FORMAT csv, HEADER false, NULL '')",
                    fh,
                    size=1_048_576,
                )
            copied = cur.rowcount

        if copied is None or copied < 0:
            cur.execute(f"SELECT COUNT(*) FROM {temp_table}")
            copied = int(cur.fetchone()[0])

        # Build composite unique constraint after bulk COPY (bulk B-tree build) & update planner stats
        cur.execute(f"ALTER TABLE {temp_table} ADD UNIQUE (pu_location_id, feature_hour)")
        cur.execute(f"ANALYZE {temp_table}")
        return int(copied)

    def _run_pg_in_tx_parity(
        self,
        cur: psycopg2.extensions.cursor,
        offline_temp: str,
        expected_grid_size: int,
        expected_snapshot_id: str,
        tol: float = PARITY_MAX_ABS_ERR,
    ) -> ParityReport:
        zof = self._t("zone_online_features")
        exact_cols = list(INTEGER_FEATURE_COLUMNS) + list(PARTIAL_WINDOW_COLUMNS) + ["data_origin_ts"]
        float_cols = list(FLOAT_FEATURE_COLUMNS)

        both_present = "o.pu_location_id IS NOT NULL AND n.pu_location_id IS NOT NULL"
        parts: list[str] = [
            "COUNT(o.pu_location_id)::BIGINT",
            "COUNT(n.pu_location_id)::BIGINT",
            f"COUNT(*) FILTER (WHERE {both_present})::BIGINT",
            "COUNT(*) FILTER (WHERE o.pu_location_id IS NOT NULL AND n.pu_location_id IS NULL)::BIGINT",
            "COUNT(*) FILTER (WHERE o.pu_location_id IS NULL AND n.pu_location_id IS NOT NULL)::BIGINT",
            (
                f"COUNT(*) FILTER (WHERE {both_present} "
                "AND (o.snapshot_id IS DISTINCT FROM %s OR n.snapshot_id IS DISTINCT FROM %s))::BIGINT"
            ),
        ]
        for col in exact_cols:
            parts.append(
                f"COUNT(*) FILTER (WHERE {both_present} AND (o.{col} IS NULL) != (n.{col} IS NULL))::BIGINT"
            )
            parts.append(
                f"COUNT(*) FILTER (WHERE {both_present} AND o.{col} IS DISTINCT FROM n.{col})::BIGINT"
            )
        for col in float_cols:
            parts.append(
                f"COUNT(*) FILTER (WHERE {both_present} AND (o.{col} IS NULL) != (n.{col} IS NULL))::BIGINT"
            )
            parts.append(
                f"COUNT(*) FILTER (WHERE {both_present} AND ("
                f"((o.{col} IS NULL) != (n.{col} IS NULL)) "
                f"OR (o.{col} IS NOT NULL AND n.{col} IS NOT NULL AND ABS(o.{col} - n.{col}) > {tol})"
                "))::BIGINT"
            )
            parts.append(
                f"COALESCE(MAX(CASE WHEN {both_present} AND o.{col} IS NOT NULL AND n.{col} IS NOT NULL "
                f"THEN ABS(o.{col} - n.{col}) ELSE 0.0 END), 0.0)::DOUBLE PRECISION"
            )

        cur.execute(
            f"""
            SELECT {", ".join(parts)}
            FROM {offline_temp} o
            FULL OUTER JOIN {zof} n
              ON o.pu_location_id = n.pu_location_id AND o.feature_hour = n.feature_hour
            """,
            (expected_snapshot_id, expected_snapshot_id),
        )
        agg = cur.fetchone()
        off_rows, on_rows, matched, missing, extra, snap_mis = [int(x) for x in agg[:6]]

        from lake.features.parity import ColumnParityStat

        col_stats: list[ColumnParityStat] = []
        idx = 6
        for col in exact_cols:
            nd, df = int(agg[idx]), int(agg[idx + 1])
            idx += 2
            col_stats.append(
                ColumnParityStat(
                    column=col,
                    compared_count=matched,
                    max_abs_err=0.0 if df == 0 else 1.0,
                    diff_count=df,
                    null_diff_count=nd,
                )
            )
        for col in float_cols:
            nd, df, me = int(agg[idx]), int(agg[idx + 1]), float(agg[idx + 2])
            idx += 3
            col_stats.append(
                ColumnParityStat(
                    column=col,
                    compared_count=matched,
                    max_abs_err=me,
                    diff_count=df,
                    null_diff_count=nd,
                )
            )

        global_max = max((c.max_abs_err for c in col_stats), default=0.0)
        total_diff = sum(c.diff_count for c in col_stats)
        coverage = (matched / expected_grid_size) if expected_grid_size > 0 else 0.0
        passed = (
            off_rows > 0
            and on_rows > 0
            and off_rows == expected_grid_size
            and on_rows == expected_grid_size
            and matched == expected_grid_size
            and missing == 0
            and extra == 0
            and snap_mis == 0
            and total_diff == 0
            and global_max <= tol
        )
        return ParityReport(
            passed=passed,
            zero_drift=bool(passed and coverage == 1.0),
            expected_grid_size=expected_grid_size,
            offline_rows=off_rows,
            online_rows=on_rows,
            matched_keys=matched,
            missing_keys=missing,
            extra_keys=extra,
            duplicate_offline_keys=0,
            duplicate_online_keys=0,
            snapshot_mismatches=snap_mis,
            coverage=coverage,
            global_max_abs_err=global_max,
            total_diff_cells=total_diff,
            column_stats=col_stats,
        )

    def publish_snapshot_atomic(
        self,
        *,
        mode: str,
        snapshot_id: str,
        parent_snapshot_id: str | None,
        expected_generation: int | None,
        batch_id: str,
        manifest_sha256: str,
        rule_version: str,
        event_start_ts: str | None,
        event_end_ts: str | None,
        offline_parquet: Path,
        online_candidate_parquet: Path,
        expected_grid_size: int,
        snapshot_metadata: dict[str, Any],
        inject_pre_commit_error: bool = False,
    ) -> dict[str, Any]:
        conn = self._connect_write()
        try:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL work_mem = '256MB'")
                cur.execute("SET LOCAL maintenance_work_mem = '256MB'")

                # 1. Lock singleton head row & verify optimistic concurrency
                cur.execute(
                    f"SELECT current_snapshot, generation FROM {self._t('release_head')} WHERE singleton_id = 1 FOR UPDATE"
                )
                head_row = cur.fetchone()
                if head_row is not None:
                    cur_snap, cur_gen = head_row[0], int(head_row[1])
                    if expected_generation is not None and cur_gen != expected_generation:
                        raise ConcurrencyConflictError(
                            f"Stale generation: expected={expected_generation}, actual={cur_gen}"
                        )
                    if parent_snapshot_id is not None and cur_snap != parent_snapshot_id and cur_snap != snapshot_id:
                        raise ConcurrencyConflictError(
                            f"Stale parent snapshot: expected={parent_snapshot_id}, actual={cur_snap}"
                        )
                else:
                    cur_gen = 0
                    if expected_generation is not None and expected_generation != 0:
                        raise ConcurrencyConflictError(
                            f"Expected existing head generation={expected_generation}, found none"
                        )

                # 2. Register snapshot row inside the same transaction (FK target)
                cur.execute(
                    f"""
                    INSERT INTO {self._t('feature_snapshots')} (
                        snapshot_id, mode, parent_snapshot_id, batch_id, manifest_sha256,
                        rule_version, event_start_ts, event_end_ts, coverage_zone_hours,
                        status, metadata
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                    ON CONFLICT (snapshot_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        metadata = EXCLUDED.metadata
                    """,
                    (
                        snapshot_id,
                        mode,
                        parent_snapshot_id,
                        batch_id,
                        manifest_sha256,
                        rule_version,
                        event_start_ts,
                        event_end_ts,
                        expected_grid_size,
                        "published",
                        json.dumps(snapshot_metadata, sort_keys=True),
                    ),
                )

                # 3. COPY candidate features to isolated temp staging table
                t_stage_start = time.perf_counter()
                staged_rows = self._copy_parquet_to_temp_table(cur, online_candidate_parquet, "_stg_online")
                if staged_rows == 0 or staged_rows != expected_grid_size:
                    raise ValueError(
                        f"Empty or incomplete online candidate refused: staged={staged_rows}, expected={expected_grid_size}"
                    )

                # 4. Idempotent UPSERT: skip update & updated_at change if identical snapshot & content
                zof = self._t("zone_online_features")
                cur.execute(f"SELECT EXISTS (SELECT 1 FROM {zof} LIMIT 1)")
                had_existing_rows = bool(cur.fetchone()[0])

                val_cols = list(FEATURE_COLUMNS) + list(PARTIAL_WINDOW_COLUMNS) + ["data_origin_ts", "snapshot_id"]
                set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in val_cols) + ", updated_at = NOW()"
                diff_cond = " OR ".join(f"{zof}.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in val_cols)
                col_list = ", ".join(ONLINE_SELECT_COLS)
                cur.execute(
                    f"""
                    INSERT INTO {zof} ({col_list})
                    SELECT {col_list} FROM _stg_online
                    ON CONFLICT (pu_location_id, feature_hour) DO UPDATE SET
                        {set_clause}
                    WHERE {diff_cond}
                    """
                )
                upserted_rows = cur.rowcount

                # 5. Delete keys absent from validated non-empty candidate
                if had_existing_rows:
                    cur.execute(
                        f"""
                        DELETE FROM {zof} t
                        WHERE NOT EXISTS (
                            SELECT 1 FROM _stg_online s
                            WHERE s.pu_location_id = t.pu_location_id AND s.feature_hour = t.feature_hour
                        )
                        """
                    )
                    deleted_rows = cur.rowcount
                else:
                    deleted_rows = 0

                if upserted_rows > 0 or deleted_rows > 0:
                    cur.execute(f"ANALYZE {zof}")
                stage_sec = time.perf_counter() - t_stage_start

                # 6. Full in-transaction Offline-vs-Online Parity check against independent offline Parquet
                t_parity_start = time.perf_counter()
                self._copy_parquet_to_temp_table(cur, offline_parquet, "_stg_offline")
                parity_report = self._run_pg_in_tx_parity(
                    cur, "_stg_offline", expected_grid_size, snapshot_id
                )
                parity_sec = time.perf_counter() - t_parity_start
                if not parity_report.zero_drift:
                    raise RuntimeError(
                        f"Parity check failed inside publish transaction: diff_cells={parity_report.total_diff_cells}, "
                        f"missing={parity_report.missing_keys}, extra={parity_report.extra_keys}"
                    )

                # 7. Pre-commit fault injection hook (verifies full transactional rollback)
                if inject_pre_commit_error:
                    raise PreCommitInjectedError("Injected fault after UPSERT and before COMMIT")

                # 8. O(1) atomic head pointer switch
                t_flip_start = time.perf_counter()
                next_gen = cur_gen + 1 if (head_row is None or head_row[0] != snapshot_id) else cur_gen
                cur.execute(
                    f"""
                    INSERT INTO {self._t('release_head')} (singleton_id, mode, current_snapshot, generation, updated_at)
                    VALUES (1, %s, %s, %s, NOW())
                    ON CONFLICT (singleton_id) DO UPDATE SET
                        mode = EXCLUDED.mode,
                        current_snapshot = EXCLUDED.current_snapshot,
                        generation = CASE
                            WHEN {self._t('release_head')}.current_snapshot IS DISTINCT FROM EXCLUDED.current_snapshot
                            THEN {self._t('release_head')}.generation + 1
                            ELSE {self._t('release_head')}.generation
                        END,
                        updated_at = CASE
                            WHEN {self._t('release_head')}.current_snapshot IS DISTINCT FROM EXCLUDED.current_snapshot
                            THEN NOW()
                            ELSE {self._t('release_head')}.updated_at
                        END
                    RETURNING generation
                    """,
                    (mode, snapshot_id, max(1, next_gen)),
                )
                final_gen = int(cur.fetchone()[0])
                flip_ms = (time.perf_counter() - t_flip_start) * 1000.0

            conn.commit()
            return {
                "snapshot_id": snapshot_id,
                "generation": final_gen,
                "staged_rows": staged_rows,
                "upserted_rows": upserted_rows,
                "deleted_rows": deleted_rows,
                "stage_sec": round(stage_sec, 4),
                "parity_sec": round(parity_sec, 4),
                "pointer_flip_ms": round(flip_ms, 4),
                "parity": parity_report.to_dict(),
            }
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def rollback_to_snapshot(
        self,
        target_snapshot_id: str | None,
        expected_generation: int | None,
        reason: str,
        run_id: str,
        batch_id: str,
        rule_version: str,
        restore_parquet: Path | None = None,
        expected_grid_size: int | None = None,
    ) -> dict[str, Any]:
        conn = self._connect_write()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT mode, current_snapshot, generation FROM {self._t('release_head')} WHERE singleton_id = 1 FOR UPDATE"
                )
                head = cur.fetchone()
                if target_snapshot_id is None:
                    # No previous good snapshot: remain unpublished
                    conn.commit()
                    return {
                        "action": "remained_unpublished",
                        "current_snapshot": head[1] if head else None,
                        "generation": int(head[2]) if head else 0,
                        "conflict": False,
                    }

                if head is not None:
                    cur_mode, cur_snap, cur_gen = head[0], head[1], int(head[2])
                    if expected_generation is not None and cur_gen > expected_generation:
                        # Concurrent publisher advanced head — refuse overwrite
                        conn.rollback()
                        self.record_dq_audit(
                            [
                                {
                                    "run_id": run_id,
                                    "batch_id": batch_id,
                                    "snapshot_id": cur_snap,
                                    "rule_id": "ROLLBACK_CONFLICT",
                                    "rule_version": rule_version,
                                    "measured_value": float(cur_gen),
                                    "threshold": float(expected_generation),
                                    "passed": False,
                                    "status": "conflict",
                                    "evidence": {"current_head": cur_snap, "target": target_snapshot_id},
                                    "rollback_from_snapshot_id": cur_snap,
                                    "rollback_to_snapshot_id": target_snapshot_id,
                                    "reason": f"concurrent_head_advanced:{reason}",
                                }
                            ]
                        )
                        return {
                            "action": "conflict_refused",
                            "current_snapshot": cur_snap,
                            "generation": cur_gen,
                            "conflict": True,
                        }

                    if cur_snap == target_snapshot_id and restore_parquet is None:
                        # Head already points to target: idempotent no-op
                        conn.commit()
                        self.record_dq_audit(
                            [
                                {
                                    "run_id": run_id,
                                    "batch_id": batch_id,
                                    "snapshot_id": target_snapshot_id,
                                    "rule_id": "ROLLBACK",
                                    "rule_version": rule_version,
                                    "measured_value": 0.0,
                                    "threshold": 0.0,
                                    "passed": True,
                                    "status": "idempotent_noop",
                                    "evidence": {"generation": cur_gen},
                                    "rollback_from_snapshot_id": cur_snap,
                                    "rollback_to_snapshot_id": target_snapshot_id,
                                    "reason": reason,
                                }
                            ]
                        )
                        return {
                            "action": "idempotent_noop",
                            "current_snapshot": cur_snap,
                            "generation": cur_gen,
                            "conflict": False,
                        }

                # Explicit historical restore from immutable offline Parquet
                if restore_parquet is None or expected_grid_size is None:
                    raise ValueError("Historical restore requires restore_parquet and expected_grid_size")

                cur.execute("SET LOCAL work_mem = '256MB'")
                cur.execute("SET LOCAL maintenance_work_mem = '256MB'")

                cur_snap = head[1] if head else None
                cur_gen = int(head[2]) if head else 0
                cur_mode = head[0] if head else "demo"
                zof = self._t("zone_online_features")
                staged = self._copy_parquet_to_temp_table(cur, restore_parquet, "_stg_restore")
                if staged != expected_grid_size:
                    raise ValueError(f"Restore parquet row mismatch: {staged} != {expected_grid_size}")

                col_list = ", ".join(ONLINE_SELECT_COLS)
                val_cols = list(FEATURE_COLUMNS) + list(PARTIAL_WINDOW_COLUMNS) + ["data_origin_ts", "snapshot_id"]
                set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in val_cols) + ", updated_at = NOW()"
                cur.execute(
                    f"""
                    INSERT INTO {zof} ({col_list})
                    SELECT {col_list} FROM _stg_restore
                    ON CONFLICT (pu_location_id, feature_hour) DO UPDATE SET {set_clause}
                    """
                )
                cur.execute(
                    f"""
                    DELETE FROM {zof} t
                    WHERE NOT EXISTS (
                        SELECT 1 FROM _stg_restore s
                        WHERE s.pu_location_id = t.pu_location_id AND s.feature_hour = t.feature_hour
                    )
                    """
                )
                cur.execute(f"ANALYZE {zof}")
                parity = self._run_pg_in_tx_parity(cur, "_stg_restore", expected_grid_size, target_snapshot_id)
                if not parity.zero_drift:
                    raise RuntimeError("Historical restore failed parity verification")

                cur.execute(
                    f"""
                    INSERT INTO {self._t('release_head')} (singleton_id, mode, current_snapshot, generation, updated_at)
                    VALUES (1, %s, %s, %s, NOW())
                    ON CONFLICT (singleton_id) DO UPDATE SET
                        current_snapshot = EXCLUDED.current_snapshot,
                        generation = {self._t('release_head')}.generation + 1,
                        updated_at = NOW()
                    RETURNING generation
                    """,
                    (cur_mode, target_snapshot_id, cur_gen + 1),
                )
                new_gen = int(cur.fetchone()[0])
            conn.commit()

            self.record_dq_audit(
                [
                    {
                        "run_id": run_id,
                        "batch_id": batch_id,
                        "snapshot_id": target_snapshot_id,
                        "rule_id": "HISTORICAL_RESTORE",
                        "rule_version": rule_version,
                        "measured_value": float(expected_grid_size),
                        "threshold": float(expected_grid_size),
                        "passed": True,
                        "status": "restored",
                        "evidence": {"generation": new_gen, "parity_zero_drift": parity.zero_drift},
                        "rollback_from_snapshot_id": cur_snap,
                        "rollback_to_snapshot_id": target_snapshot_id,
                        "reason": reason,
                    }
                ]
            )
            return {
                "action": "restored",
                "current_snapshot": target_snapshot_id,
                "generation": new_gen,
                "conflict": False,
                "parity": parity.to_dict(),
            }
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def record_lineage_attempts(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        conn = self._connect_write()
        try:
            with conn.cursor() as cur:
                for rec in records:
                    cur.execute(
                        f"""
                        INSERT INTO {self._t('lineage_runs')} (
                            run_id, node_name, attempt, batch_id, snapshot_id, status,
                            started_at, ended_at, input_digest, output_digest, error_code,
                            source_tables, target_tables, column_lineage
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb)
                        ON CONFLICT (run_id, node_name, attempt) DO UPDATE SET
                            snapshot_id = EXCLUDED.snapshot_id,
                            status = EXCLUDED.status,
                            ended_at = EXCLUDED.ended_at,
                            output_digest = EXCLUDED.output_digest,
                            error_code = EXCLUDED.error_code
                        """,
                        (
                            rec["run_id"],
                            rec["node_name"],
                            int(rec["attempt"]),
                            rec["batch_id"],
                            rec.get("snapshot_id"),
                            rec["status"],
                            rec["started_at"],
                            rec.get("ended_at"),
                            rec.get("input_digest"),
                            rec.get("output_digest"),
                            rec.get("error_code"),
                            json.dumps(rec.get("source_tables", [])),
                            json.dumps(rec.get("target_tables", [])),
                            json.dumps(rec.get("column_lineage", [])),
                        ),
                    )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def record_dq_audit(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        conn = self._connect_write()
        try:
            with conn.cursor() as cur:
                for rec in records:
                    cur.execute(
                        f"""
                        INSERT INTO {self._t('dq_audit_log')} (
                            run_id, batch_id, snapshot_id, rule_id, rule_version,
                            measured_value, threshold, passed, status, evidence,
                            rollback_from_snapshot_id, rollback_to_snapshot_id, reason
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s)
                        """,
                        (
                            rec["run_id"],
                            rec["batch_id"],
                            rec.get("snapshot_id"),
                            rec["rule_id"],
                            rec["rule_version"],
                            rec.get("measured_value"),
                            rec.get("threshold"),
                            bool(rec["passed"]),
                            rec["status"],
                            json.dumps(rec.get("evidence", {}), sort_keys=True),
                            rec.get("rollback_from_snapshot_id"),
                            rec.get("rollback_to_snapshot_id"),
                            rec.get("reason"),
                        ),
                    )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _format_online_item(
        req: dict[str, Any],
        fhr: datetime,
        snap_id: str,
        hit: bool,
        feat_vals: tuple[Any, ...],
        pw_vals: tuple[Any, ...],
        origin_val: Any,
    ) -> dict[str, Any]:
        ev_ts: datetime = req["event_ts"].astimezone(UTC)
        freshness = round((ev_ts - fhr).total_seconds(), 6)
        if hit:
            feat_dict = {
                col: (
                    int(val)
                    if is_int and val is not None
                    else (float(val) if val is not None else None)
                )
                for (col, is_int), val in zip(_FEAT_COL_SPECS, feat_vals, strict=True)
            }
            pw_map = {
                "1h": bool(pw_vals[0]),
                "24h": bool(pw_vals[1]),
                "7d": bool(pw_vals[2]),
            }
            origin_iso = format_utc_iso(origin_val) if origin_val is not None else None
            return {
                "request_id": req["request_id"],
                "pu_location_id": int(req["pu_location_id"]),
                "event_ts": format_utc_iso(ev_ts),
                "snapshot_id": snap_id,
                "as_of_ts": format_utc_iso(fhr),
                "freshness_sec": freshness,
                "hit": True,
                "partial_window": pw_map["1h"] or pw_map["24h"] or pw_map["7d"],
                "partial_windows": pw_map,
                "data_origin_ts": origin_iso,
                "features": feat_dict,
            }
        return {
            "request_id": req["request_id"],
            "pu_location_id": int(req["pu_location_id"]),
            "event_ts": format_utc_iso(ev_ts),
            "snapshot_id": snap_id,
            "as_of_ts": format_utc_iso(fhr),
            "freshness_sec": freshness,
            "hit": False,
            "partial_window": None,
            "partial_windows": None,
            "data_origin_ts": None,
            "features": None,
        }

    def fetch_online_batch(
        self,
        requests: list[dict[str, Any]],
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        if not requests:
            return self.get_release_head(), []

        pool = self._get_pool()
        conn = pool.getconn()
        try:
            # Fast path for single-key lookup: 1 round-trip direct PK lookup pinned to release_head!
            if len(requests) == 1:
                req = requests[0]
                fhr = floor_utc_hour(req["event_ts"])
                with conn.cursor() as cur:
                    cur.execute(self._sql_fetch_single, (int(req["pu_location_id"]), fhr))
                    row = cur.fetchone()
                if not row:
                    return None, []
                head = {
                    "mode": row[0],
                    "current_snapshot": row[1],
                    "generation": int(row[2]),
                    "updated_at": format_utc_iso(row[3]),
                }
                item = self._format_online_item(
                    req=req,
                    fhr=fhr,
                    snap_id=row[1],
                    hit=bool(row[4]),
                    feat_vals=row[5 : 5 + _NUM_FEATURES],
                    pw_vals=row[5 + _NUM_FEATURES : 8 + _NUM_FEATURES],
                    origin_val=row[-2],
                )
                return head, [item]

            # Batch path (2..256 keys): single-statement MVCC-consistent set-join pinned to release_head!
            zones_arg = [int(r["pu_location_id"]) for r in requests]
            hours_arg = [floor_utc_hour(r["event_ts"]) for r in requests]
            ords_arg = list(range(len(requests)))
            with conn.cursor() as cur:
                cur.execute(self._sql_fetch_batch, (ords_arg, zones_arg, hours_arg))
                rows = cur.fetchall()
            if not rows:
                return None, []
            first = rows[0]
            snap_id = first[1]
            head = {
                "mode": first[0],
                "current_snapshot": snap_id,
                "generation": int(first[2]),
                "updated_at": format_utc_iso(first[3]),
            }
            items = [
                self._format_online_item(
                    req=req,
                    fhr=fhr,
                    snap_id=snap_id,
                    hit=bool(row[5]),
                    feat_vals=row[6 : 6 + _NUM_FEATURES],
                    pw_vals=row[6 + _NUM_FEATURES : 9 + _NUM_FEATURES],
                    origin_val=row[-2],
                )
                for row, req, fhr in zip(rows, requests, hours_arg, strict=True)
            ]
            return head, items
        finally:
            pool.putconn(conn)

    def list_snapshots(self, limit: int = 20, cursor: str | None = None) -> dict[str, Any]:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                if cursor and "|" in cursor:
                    c_ts, c_id = cursor.split("|", 1)
                    cur.execute(
                        f"""
                        SELECT snapshot_id, mode, parent_snapshot_id, batch_id, manifest_sha256,
                               rule_version, event_start_ts, event_end_ts, coverage_zone_hours,
                               status, published_at, metadata
                        FROM {self._t('feature_snapshots')}
                        WHERE (published_at, snapshot_id) < (%s::timestamptz, %s)
                        ORDER BY published_at DESC, snapshot_id DESC
                        LIMIT %s
                        """,
                        (c_ts, c_id, limit + 1),
                    )
                else:
                    cur.execute(
                        f"""
                        SELECT snapshot_id, mode, parent_snapshot_id, batch_id, manifest_sha256,
                               rule_version, event_start_ts, event_end_ts, coverage_zone_hours,
                               status, published_at, metadata
                        FROM {self._t('feature_snapshots')}
                        ORDER BY published_at DESC, snapshot_id DESC
                        LIMIT %s
                        """,
                        (limit + 1,),
                    )
                rows = cur.fetchall()
            conn.commit()
            has_more = len(rows) > limit
            page_rows = rows[:limit]
            items = []
            for r in page_rows:
                items.append(
                    {
                        "snapshot_id": r[0],
                        "mode": r[1],
                        "parent_snapshot_id": r[2],
                        "batch_id": r[3],
                        "manifest_sha256": r[4],
                        "rule_version": r[5],
                        "event_start_ts": format_utc_iso(r[6]) if r[6] else None,
                        "event_end_ts": format_utc_iso(r[7]) if r[7] else None,
                        "coverage_zone_hours": int(r[8]),
                        "status": r[9],
                        "published_at": format_utc_iso(r[10]),
                        "metadata": r[11] or {},
                    }
                )
            next_cursor = None
            if has_more and items:
                last = items[-1]
                next_cursor = f"{last['published_at']}|{last['snapshot_id']}"
            return {"items": items, "next_cursor": next_cursor}
        finally:
            pool.putconn(conn)

    def get_lineage_runs(self, snapshot_id: str | None = None) -> list[dict[str, Any]]:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                if snapshot_id:
                    cur.execute(
                        f"""
                        SELECT run_id, node_name, attempt, batch_id, snapshot_id, status,
                               started_at, ended_at, input_digest, output_digest, error_code,
                               source_tables, target_tables, column_lineage
                        FROM {self._t('lineage_runs')}
                        WHERE snapshot_id = %s
                        ORDER BY started_at ASC, attempt ASC
                        """,
                        (snapshot_id,),
                    )
                else:
                    cur.execute(
                        f"""
                        SELECT run_id, node_name, attempt, batch_id, snapshot_id, status,
                               started_at, ended_at, input_digest, output_digest, error_code,
                               source_tables, target_tables, column_lineage
                        FROM {self._t('lineage_runs')}
                        ORDER BY started_at DESC, attempt DESC
                        LIMIT 200
                        """
                    )
                rows = cur.fetchall()
            conn.commit()
            return [
                {
                    "run_id": r[0],
                    "node_name": r[1],
                    "attempt": int(r[2]),
                    "batch_id": r[3],
                    "snapshot_id": r[4],
                    "status": r[5],
                    "started_at": format_utc_iso(r[6]),
                    "ended_at": format_utc_iso(r[7]) if r[7] else None,
                    "input_digest": r[8],
                    "output_digest": r[9],
                    "error_code": r[10],
                    "source_tables": r[11] or [],
                    "target_tables": r[12] or [],
                    "column_lineage": r[13] or [],
                }
                for r in rows
            ]
        finally:
            pool.putconn(conn)

    def get_dq_audit_logs(self, snapshot_id: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                if snapshot_id:
                    cur.execute(
                        f"""
                        SELECT audit_id, run_id, batch_id, snapshot_id, rule_id, rule_version,
                               measured_value, threshold, passed, status, evidence,
                               rollback_from_snapshot_id, rollback_to_snapshot_id, reason, created_at
                        FROM {self._t('dq_audit_log')}
                        WHERE snapshot_id = %s OR rollback_to_snapshot_id = %s
                        ORDER BY audit_id DESC
                        LIMIT %s
                        """,
                        (snapshot_id, snapshot_id, limit),
                    )
                else:
                    cur.execute(
                        f"""
                        SELECT audit_id, run_id, batch_id, snapshot_id, rule_id, rule_version,
                               measured_value, threshold, passed, status, evidence,
                               rollback_from_snapshot_id, rollback_to_snapshot_id, reason, created_at
                        FROM {self._t('dq_audit_log')}
                        ORDER BY audit_id DESC
                        LIMIT %s
                        """,
                        (limit,),
                    )
                rows = cur.fetchall()
            conn.commit()
            return [
                {
                    "audit_id": int(r[0]),
                    "run_id": r[1],
                    "batch_id": r[2],
                    "snapshot_id": r[3],
                    "rule_id": r[4],
                    "rule_version": r[5],
                    "measured_value": float(r[6]) if r[6] is not None else None,
                    "threshold": float(r[7]) if r[7] is not None else None,
                    "passed": bool(r[8]),
                    "status": r[9],
                    "evidence": r[10] or {},
                    "rollback_from_snapshot_id": r[11],
                    "rollback_to_snapshot_id": r[12],
                    "reason": r[13],
                    "created_at": format_utc_iso(r[14]),
                }
                for r in rows
            ]
        finally:
            pool.putconn(conn)

    def compute_online_fingerprints(self) -> dict[str, Any]:
        conn = self._connect_write()
        try:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL work_mem = '128MB'")
                cur.execute(
                    f"SELECT current_snapshot, generation FROM {self._t('release_head')} WHERE singleton_id = 1"
                )
                head = cur.fetchone()
                cur.execute(
                    f"""
                    WITH per_zone AS (
                        SELECT
                            pu_location_id,
                            COUNT(*)::BIGINT AS cnt,
                            md5(string_agg(
                                CAST(pu_location_id AS TEXT) || '|' ||
                                CAST(EXTRACT(EPOCH FROM feature_hour)::BIGINT AS TEXT),
                                ',' ORDER BY feature_hour ASC
                            )) AS z_key_md5,
                            md5(string_agg(
                                CAST(pu_location_id AS TEXT) || '|' ||
                                CAST(EXTRACT(EPOCH FROM feature_hour)::BIGINT AS TEXT) || '|' ||
                                CAST(demand_1h AS TEXT) || '|' ||
                                COALESCE(ROUND(mean_fare_1h::numeric, 9)::TEXT, 'NULL') || '|' ||
                                CAST(demand_24h AS TEXT) || '|' ||
                                COALESCE(ROUND(mean_fare_24h::numeric, 9)::TEXT, 'NULL') || '|' ||
                                CAST(demand_7d AS TEXT) || '|' ||
                                COALESCE(ROUND(mean_fare_7d::numeric, 9)::TEXT, 'NULL') || '|' ||
                                snapshot_id,
                                ',' ORDER BY feature_hour ASC
                            )) AS z_row_md5
                        FROM {self._t('zone_online_features')}
                        GROUP BY pu_location_id
                    )
                    SELECT
                        COALESCE(SUM(cnt), 0)::BIGINT,
                        md5(COALESCE(string_agg(
                            CAST(pu_location_id AS TEXT) || ':' || z_key_md5,
                            ',' ORDER BY pu_location_id ASC
                        ), '')) AS key_digest,
                        md5(COALESCE(string_agg(
                            CAST(pu_location_id AS TEXT) || ':' || z_row_md5,
                            ',' ORDER BY pu_location_id ASC
                        ), '')) AS row_digest
                    FROM per_zone
                    """
                )
                row = cur.fetchone()
            conn.commit()
            return {
                "head_snapshot_id": head[0] if head else None,
                "generation": int(head[1]) if head else 0,
                "online_row_count": int(row[0]),
                "online_key_set_digest": row[1],
                "online_ordered_digest": row[2],
            }
        finally:
            conn.close()

    def count_rows_for_snapshot(self, snapshot_id: str) -> int:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT COUNT(*) FROM {self._t('zone_online_features')} WHERE snapshot_id = %s",
                    (snapshot_id,),
                )
                cnt = int(cur.fetchone()[0])
            conn.commit()
            return cnt
        finally:
            pool.putconn(conn)

    def sample_valid_keys(self, limit: int = 1000, seed: int = 2026) -> list[tuple[int, datetime]]:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT pu_location_id, feature_hour
                    FROM {self._t('zone_online_features')}
                    ORDER BY md5(CAST(pu_location_id AS TEXT) || ':' || CAST(EXTRACT(EPOCH FROM feature_hour)::BIGINT AS TEXT) || ':{seed}')
                    LIMIT %s
                    """,
                    (limit,),
                )
                rows = cur.fetchall()
            conn.commit()
            return [(int(r[0]), r[1].astimezone(UTC)) for r in rows]
        finally:
            pool.putconn(conn)


class LocalFileFeatureStore(FeatureStore):
    """File-backed transactional fallback store (SQLite metadata + in-memory feature index)
    used when LAKE_DATABASE_URL is not configured (e.g., unit tests or offline --demo).
    """

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.state_dir / "metadata.sqlite"
        self.online_parquet = self.state_dir / "zone_online_features.parquet"
        self._lock = threading.RLock()
        self._cache_snapshot: str | None = None
        self._cache_index: dict[tuple[int, int], int] = {}
        self._cache_cols: tuple[pa.Array, ...] = ()
        self._cache_rows: dict[tuple[int, int], tuple[Any, ...]] = {}
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS feature_snapshots (
                    snapshot_id TEXT PRIMARY KEY,
                    mode TEXT NOT NULL,
                    parent_snapshot_id TEXT,
                    batch_id TEXT NOT NULL,
                    manifest_sha256 TEXT NOT NULL,
                    rule_version TEXT NOT NULL,
                    event_start_ts TEXT,
                    event_end_ts TEXT,
                    coverage_zone_hours INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    published_at TEXT NOT NULL,
                    metadata TEXT NOT NULL DEFAULT '{}'
                );
                CREATE TABLE IF NOT EXISTS release_head (
                    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                    mode TEXT NOT NULL,
                    current_snapshot TEXT NOT NULL,
                    generation INTEGER NOT NULL DEFAULT 1,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS lineage_runs (
                    run_id TEXT NOT NULL,
                    node_name TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    batch_id TEXT NOT NULL,
                    snapshot_id TEXT,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    ended_at TEXT,
                    input_digest TEXT,
                    output_digest TEXT,
                    error_code TEXT,
                    source_tables TEXT NOT NULL DEFAULT '[]',
                    target_tables TEXT NOT NULL DEFAULT '[]',
                    column_lineage TEXT NOT NULL DEFAULT '[]',
                    UNIQUE (run_id, node_name, attempt)
                );
                CREATE TABLE IF NOT EXISTS dq_audit_log (
                    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    batch_id TEXT NOT NULL,
                    snapshot_id TEXT,
                    rule_id TEXT NOT NULL,
                    rule_version TEXT NOT NULL,
                    measured_value REAL,
                    threshold REAL,
                    passed INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    evidence TEXT NOT NULL DEFAULT '{}',
                    rollback_from_snapshot_id TEXT,
                    rollback_to_snapshot_id TEXT,
                    reason TEXT,
                    created_at TEXT NOT NULL
                );
                """
            )

    def migrate(self, sql_file: Path) -> None:
        self._init_db()

    def _invalidate_cache(self) -> None:
        self._cache_snapshot = None
        self._cache_index = {}
        self._cache_cols = ()
        self._cache_rows = {}

    def _ensure_cache(self, expected_snapshot: str) -> None:
        if self._cache_snapshot == expected_snapshot and self._cache_index:
            return
        with self._lock:
            if self._cache_snapshot == expected_snapshot and self._cache_index:
                return
            if not self.online_parquet.exists():
                self._invalidate_cache()
                return
            table = pq.read_table(self.online_parquet, columns=ONLINE_SELECT_COLS)
            if table.num_rows == 0:
                self._invalidate_cache()
                self._cache_snapshot = expected_snapshot
                return
            combined = table.combine_chunks()
            zones = combined.column(0).to_pylist()
            hr_col = combined.column(1)
            if pa.types.is_timestamp(hr_col.type):
                if hr_col.type.tz is None:
                    hr_col = pc.assume_timezone(hr_col, "UTC")
                hr_epochs = pc.cast(
                    pc.cast(hr_col, pa.timestamp("s", tz="UTC"), safe=False),
                    pa.int64(),
                ).to_pylist()
            else:
                hr_epochs = [int(dt.astimezone(UTC).timestamp()) for dt in hr_col.to_pylist()]
            self._cache_index = dict(
                zip(zip(zones, hr_epochs, strict=True), range(combined.num_rows), strict=True)
            )
            self._cache_cols = tuple(
                combined.column(c).chunk(0) for c in range(2, len(ONLINE_SELECT_COLS))
            )
            self._cache_rows = {}
            self._cache_snapshot = expected_snapshot

    def health_check(self) -> dict[str, Any]:
        head = self.get_release_head()
        return {
            "db_ok": True,
            "backend": "local_file",
            "release_head": head,
        }

    def get_release_head(self) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT mode, current_snapshot, generation, updated_at FROM release_head WHERE singleton_id = 1"
            ).fetchone()
            if not row:
                return None
            return dict(row)

    def get_snapshot(self, snapshot_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM feature_snapshots WHERE snapshot_id = ?",
                (snapshot_id,),
            ).fetchone()
        if not row:
            return None
        d = dict(row)
        d["metadata"] = json.loads(d["metadata"]) if isinstance(d["metadata"], str) else d["metadata"]
        return d

    def publish_snapshot_atomic(
        self,
        *,
        mode: str,
        snapshot_id: str,
        parent_snapshot_id: str | None,
        expected_generation: int | None,
        batch_id: str,
        manifest_sha256: str,
        rule_version: str,
        event_start_ts: str | None,
        event_end_ts: str | None,
        offline_parquet: Path,
        online_candidate_parquet: Path,
        expected_grid_size: int,
        snapshot_metadata: dict[str, Any],
        inject_pre_commit_error: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            head = self.get_release_head()
            if head is not None:
                cur_snap, cur_gen = head["current_snapshot"], int(head["generation"])
                if expected_generation is not None and cur_gen != expected_generation:
                    raise ConcurrencyConflictError(
                        f"Stale generation: expected={expected_generation}, actual={cur_gen}"
                    )
                if parent_snapshot_id is not None and cur_snap != parent_snapshot_id and cur_snap != snapshot_id:
                    raise ConcurrencyConflictError(
                        f"Stale parent snapshot: expected={parent_snapshot_id}, actual={cur_snap}"
                    )
            else:
                cur_gen = 0

            t_stage = time.perf_counter()
            pf = pq.ParquetFile(online_candidate_parquet)
            staged_rows = pf.metadata.num_rows
            if staged_rows == 0 or staged_rows != expected_grid_size:
                raise ValueError(f"Empty or incomplete online candidate: {staged_rows} != {expected_grid_size}")

            tmp_parquet = self.state_dir / f".tmp_online_{snapshot_id}.parquet"
            tmp_parquet.write_bytes(online_candidate_parquet.read_bytes())
            stage_sec = time.perf_counter() - t_stage

            t_parity = time.perf_counter()
            con = duckdb.connect()
            try:
                parity_report = run_parquet_parity_check(
                    con, offline_parquet, tmp_parquet, expected_grid_size, snapshot_id
                )
            finally:
                con.close()
            parity_sec = time.perf_counter() - t_parity

            if not parity_report.zero_drift:
                tmp_parquet.unlink(missing_ok=True)
                raise RuntimeError(f"Parity failed: diff_cells={parity_report.total_diff_cells}")

            if inject_pre_commit_error:
                tmp_parquet.unlink(missing_ok=True)
                raise PreCommitInjectedError("Injected fault after UPSERT and before COMMIT")

            t_flip = time.perf_counter()
            same_snap = head is not None and head["current_snapshot"] == snapshot_id
            next_gen = cur_gen if same_snap else (cur_gen + 1)
            now_iso = _utc_now_iso()

            os.replace(tmp_parquet, self.online_parquet)
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO feature_snapshots (
                        snapshot_id, mode, parent_snapshot_id, batch_id, manifest_sha256,
                        rule_version, event_start_ts, event_end_ts, coverage_zone_hours,
                        status, published_at, metadata
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (snapshot_id) DO UPDATE SET
                        status = excluded.status,
                        metadata = excluded.metadata
                    """,
                    (
                        snapshot_id,
                        mode,
                        parent_snapshot_id,
                        batch_id,
                        manifest_sha256,
                        rule_version,
                        event_start_ts,
                        event_end_ts,
                        expected_grid_size,
                        "published",
                        now_iso,
                        json.dumps(snapshot_metadata, sort_keys=True),
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO release_head (singleton_id, mode, current_snapshot, generation, updated_at)
                    VALUES (1, ?, ?, ?, ?)
                    ON CONFLICT (singleton_id) DO UPDATE SET
                        mode = excluded.mode,
                        current_snapshot = excluded.current_snapshot,
                        generation = excluded.generation,
                        updated_at = CASE
                            WHEN release_head.current_snapshot != excluded.current_snapshot THEN excluded.updated_at
                            ELSE release_head.updated_at
                        END
                    """,
                    (mode, snapshot_id, next_gen, now_iso),
                )
            self._invalidate_cache()
            flip_ms = (time.perf_counter() - t_flip) * 1000.0
            return {
                "snapshot_id": snapshot_id,
                "generation": next_gen,
                "staged_rows": staged_rows,
                "upserted_rows": 0 if same_snap else staged_rows,
                "deleted_rows": 0,
                "stage_sec": round(stage_sec, 4),
                "parity_sec": round(parity_sec, 4),
                "pointer_flip_ms": round(flip_ms, 4),
                "parity": parity_report.to_dict(),
            }

    def rollback_to_snapshot(
        self,
        target_snapshot_id: str | None,
        expected_generation: int | None,
        reason: str,
        run_id: str,
        batch_id: str,
        rule_version: str,
        restore_parquet: Path | None = None,
        expected_grid_size: int | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            head = self.get_release_head()
            if target_snapshot_id is None:
                return {
                    "action": "remained_unpublished",
                    "current_snapshot": head["current_snapshot"] if head else None,
                    "generation": int(head["generation"]) if head else 0,
                    "conflict": False,
                }
            if head is not None:
                cur_snap, cur_gen = head["current_snapshot"], int(head["generation"])
                if expected_generation is not None and cur_gen > expected_generation:
                    self.record_dq_audit(
                        [
                            {
                                "run_id": run_id,
                                "batch_id": batch_id,
                                "snapshot_id": cur_snap,
                                "rule_id": "ROLLBACK_CONFLICT",
                                "rule_version": rule_version,
                                "measured_value": float(cur_gen),
                                "threshold": float(expected_generation),
                                "passed": False,
                                "status": "conflict",
                                "evidence": {"current_head": cur_snap, "target": target_snapshot_id},
                                "rollback_from_snapshot_id": cur_snap,
                                "rollback_to_snapshot_id": target_snapshot_id,
                                "reason": f"concurrent_head_advanced:{reason}",
                            }
                        ]
                    )
                    return {
                        "action": "conflict_refused",
                        "current_snapshot": cur_snap,
                        "generation": cur_gen,
                        "conflict": True,
                    }
                if cur_snap == target_snapshot_id and restore_parquet is None:
                    self.record_dq_audit(
                        [
                            {
                                "run_id": run_id,
                                "batch_id": batch_id,
                                "snapshot_id": target_snapshot_id,
                                "rule_id": "ROLLBACK",
                                "rule_version": rule_version,
                                "measured_value": 0.0,
                                "threshold": 0.0,
                                "passed": True,
                                "status": "idempotent_noop",
                                "evidence": {"generation": cur_gen},
                                "rollback_from_snapshot_id": cur_snap,
                                "rollback_to_snapshot_id": target_snapshot_id,
                                "reason": reason,
                            }
                        ]
                    )
                    return {
                        "action": "idempotent_noop",
                        "current_snapshot": cur_snap,
                        "generation": cur_gen,
                        "conflict": False,
                    }

            if restore_parquet is None or expected_grid_size is None:
                raise ValueError("Historical restore requires restore_parquet and expected_grid_size")

            tmp_parquet = self.state_dir / f".tmp_restore_{target_snapshot_id}.parquet"
            tmp_parquet.write_bytes(restore_parquet.read_bytes())
            con = duckdb.connect()
            try:
                parity = run_parquet_parity_check(
                    con, restore_parquet, tmp_parquet, expected_grid_size, target_snapshot_id
                )
            finally:
                con.close()
            if not parity.zero_drift:
                tmp_parquet.unlink(missing_ok=True)
                raise RuntimeError("Historical restore failed parity verification")

            cur_snap = head["current_snapshot"] if head else None
            cur_gen = int(head["generation"]) if head else 0
            cur_mode = head["mode"] if head else "demo"
            new_gen = cur_gen + 1
            os.replace(tmp_parquet, self.online_parquet)
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO release_head (singleton_id, mode, current_snapshot, generation, updated_at)
                    VALUES (1, ?, ?, ?, ?)
                    ON CONFLICT (singleton_id) DO UPDATE SET
                        current_snapshot = excluded.current_snapshot,
                        generation = excluded.generation,
                        updated_at = excluded.updated_at
                    """,
                    (cur_mode, target_snapshot_id, new_gen, _utc_now_iso()),
                )
            self._invalidate_cache()
            self.record_dq_audit(
                [
                    {
                        "run_id": run_id,
                        "batch_id": batch_id,
                        "snapshot_id": target_snapshot_id,
                        "rule_id": "HISTORICAL_RESTORE",
                        "rule_version": rule_version,
                        "measured_value": float(expected_grid_size),
                        "threshold": float(expected_grid_size),
                        "passed": True,
                        "status": "restored",
                        "evidence": {"generation": new_gen, "parity_zero_drift": parity.zero_drift},
                        "rollback_from_snapshot_id": cur_snap,
                        "rollback_to_snapshot_id": target_snapshot_id,
                        "reason": reason,
                    }
                ]
            )
            return {
                "action": "restored",
                "current_snapshot": target_snapshot_id,
                "generation": new_gen,
                "conflict": False,
                "parity": parity.to_dict(),
            }

    def record_lineage_attempts(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        with self._connect() as conn:
            for rec in records:
                conn.execute(
                    """
                    INSERT INTO lineage_runs (
                        run_id, node_name, attempt, batch_id, snapshot_id, status,
                        started_at, ended_at, input_digest, output_digest, error_code,
                        source_tables, target_tables, column_lineage
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (run_id, node_name, attempt) DO UPDATE SET
                        snapshot_id = excluded.snapshot_id,
                        status = excluded.status,
                        ended_at = excluded.ended_at,
                        output_digest = excluded.output_digest,
                        error_code = excluded.error_code
                    """,
                    (
                        rec["run_id"],
                        rec["node_name"],
                        int(rec["attempt"]),
                        rec["batch_id"],
                        rec.get("snapshot_id"),
                        rec["status"],
                        rec["started_at"],
                        rec.get("ended_at"),
                        rec.get("input_digest"),
                        rec.get("output_digest"),
                        rec.get("error_code"),
                        json.dumps(rec.get("source_tables", [])),
                        json.dumps(rec.get("target_tables", [])),
                        json.dumps(rec.get("column_lineage", [])),
                    ),
                )

    def record_dq_audit(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        now_iso = _utc_now_iso()
        with self._connect() as conn:
            for rec in records:
                conn.execute(
                    """
                    INSERT INTO dq_audit_log (
                        run_id, batch_id, snapshot_id, rule_id, rule_version,
                        measured_value, threshold, passed, status, evidence,
                        rollback_from_snapshot_id, rollback_to_snapshot_id, reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rec["run_id"],
                        rec["batch_id"],
                        rec.get("snapshot_id"),
                        rec["rule_id"],
                        rec["rule_version"],
                        rec.get("measured_value"),
                        rec.get("threshold"),
                        1 if rec["passed"] else 0,
                        rec["status"],
                        json.dumps(rec.get("evidence", {}), sort_keys=True),
                        rec.get("rollback_from_snapshot_id"),
                        rec.get("rollback_to_snapshot_id"),
                        rec.get("reason"),
                        now_iso,
                    ),
                )

    def fetch_online_batch(
        self,
        requests: list[dict[str, Any]],
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        head = self.get_release_head()
        if head is None:
            return None, []
        snap_id = head["current_snapshot"]
        self._ensure_cache(snap_id)
        with self._lock:
            cache_index = self._cache_index
            cache_cols = self._cache_cols
            cache_rows = self._cache_rows

        items: list[dict[str, Any]] = []
        for req in requests:
            ev_ts: datetime = req["event_ts"].astimezone(UTC)
            fhr = floor_utc_hour(ev_ts)
            freshness = (ev_ts - fhr).total_seconds()
            key = (int(req["pu_location_id"]), int(fhr.timestamp()))
            cached = cache_rows.get(key)
            if cached is None:
                row_idx = cache_index.get(key)
                if row_idx is not None:
                    cached = tuple(col[row_idx].as_py() for col in cache_cols)
                    cache_rows[key] = cached
            if cached is not None and cached[-1] == snap_id:
                feat_dict = {
                    col: (
                        int(val)
                        if col in INTEGER_FEATURE_COLUMNS and val is not None
                        else (float(val) if val is not None else None)
                    )
                    for col, val in zip(FEATURE_COLUMNS, cached[: len(FEATURE_COLUMNS)], strict=True)
                }
                pw_vals = cached[len(FEATURE_COLUMNS) : len(FEATURE_COLUMNS) + 3]
                pw_map = {"1h": bool(pw_vals[0]), "24h": bool(pw_vals[1]), "7d": bool(pw_vals[2])}
                origin_val = cached[-2]
                origin_iso = format_utc_iso(origin_val) if isinstance(origin_val, datetime) else str(origin_val)
                items.append(
                    {
                        "request_id": req["request_id"],
                        "pu_location_id": int(req["pu_location_id"]),
                        "event_ts": format_utc_iso(ev_ts),
                        "snapshot_id": snap_id,
                        "as_of_ts": format_utc_iso(fhr),
                        "freshness_sec": round(freshness, 6),
                        "hit": True,
                        "partial_window": any(pw_map.values()),
                        "partial_windows": pw_map,
                        "data_origin_ts": origin_iso,
                        "features": feat_dict,
                    }
                )
            else:
                items.append(
                    {
                        "request_id": req["request_id"],
                        "pu_location_id": int(req["pu_location_id"]),
                        "event_ts": format_utc_iso(ev_ts),
                        "snapshot_id": snap_id,
                        "as_of_ts": format_utc_iso(fhr),
                        "freshness_sec": round(freshness, 6),
                        "hit": False,
                        "partial_window": None,
                        "partial_windows": None,
                        "data_origin_ts": None,
                        "features": None,
                    }
                )
        return head, items

    def list_snapshots(self, limit: int = 20, cursor: str | None = None) -> dict[str, Any]:
        with self._connect() as conn:
            if cursor and "|" in cursor:
                c_ts, c_id = cursor.split("|", 1)
                rows = conn.execute(
                    """
                    SELECT * FROM feature_snapshots
                    WHERE (published_at < ?) OR (published_at = ? AND snapshot_id < ?)
                    ORDER BY published_at DESC, snapshot_id DESC
                    LIMIT ?
                    """,
                    (c_ts, c_ts, c_id, limit + 1),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM feature_snapshots
                    ORDER BY published_at DESC, snapshot_id DESC
                    LIMIT ?
                    """,
                    (limit + 1,),
                ).fetchall()
        has_more = len(rows) > limit
        items = []
        for r in rows[:limit]:
            d = dict(r)
            d["metadata"] = json.loads(d["metadata"]) if isinstance(d["metadata"], str) else d["metadata"]
            items.append(d)
        next_cursor = f"{items[-1]['published_at']}|{items[-1]['snapshot_id']}" if (has_more and items) else None
        return {"items": items, "next_cursor": next_cursor}

    def get_lineage_runs(self, snapshot_id: str | None = None) -> list[dict[str, Any]]:
        with self._connect() as conn:
            if snapshot_id:
                rows = conn.execute(
                    "SELECT * FROM lineage_runs WHERE snapshot_id = ? ORDER BY started_at ASC, attempt ASC",
                    (snapshot_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM lineage_runs ORDER BY started_at DESC, attempt DESC LIMIT 200"
                ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            for k in ("source_tables", "target_tables", "column_lineage"):
                d[k] = json.loads(d[k]) if isinstance(d[k], str) else d[k]
            out.append(d)
        return out

    def get_dq_audit_logs(self, snapshot_id: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        with self._connect() as conn:
            if snapshot_id:
                rows = conn.execute(
                    """
                    SELECT * FROM dq_audit_log
                    WHERE snapshot_id = ? OR rollback_to_snapshot_id = ?
                    ORDER BY audit_id DESC LIMIT ?
                    """,
                    (snapshot_id, snapshot_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM dq_audit_log ORDER BY audit_id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["passed"] = bool(d["passed"])
            d["evidence"] = json.loads(d["evidence"]) if isinstance(d["evidence"], str) else d["evidence"]
            out.append(d)
        return out

    def compute_online_fingerprints(self) -> dict[str, Any]:
        head = self.get_release_head()
        if not self.online_parquet.exists():
            return {
                "head_snapshot_id": head["current_snapshot"] if head else None,
                "generation": int(head["generation"]) if head else 0,
                "online_row_count": 0,
                "online_key_set_digest": hashlib.sha256(b"").hexdigest(),
                "online_ordered_digest": hashlib.sha256(b"").hexdigest(),
            }
        con = duckdb.connect()
        try:
            con.execute("SET TimeZone='UTC'")
            p = "'" + self.online_parquet.resolve().as_posix().replace("'", "''") + "'"
            row = con.execute(
                f"""
                WITH per_zone AS (
                    SELECT
                        pu_location_id,
                        COUNT(*)::BIGINT AS cnt,
                        md5(string_agg(
                            CAST(pu_location_id AS VARCHAR) || '|' || CAST(epoch(feature_hour)::BIGINT AS VARCHAR),
                            ',' ORDER BY feature_hour ASC
                        )) AS z_key_md5,
                        md5(string_agg(
                            CAST(pu_location_id AS VARCHAR) || '|' ||
                            CAST(epoch(feature_hour)::BIGINT AS VARCHAR) || '|' ||
                            CAST(demand_1h AS VARCHAR) || '|' ||
                            COALESCE(CAST(ROUND(mean_fare_1h, 9) AS VARCHAR), 'NULL') || '|' ||
                            CAST(demand_24h AS VARCHAR) || '|' ||
                            COALESCE(CAST(ROUND(mean_fare_24h, 9) AS VARCHAR), 'NULL') || '|' ||
                            CAST(demand_7d AS VARCHAR) || '|' ||
                            COALESCE(CAST(ROUND(mean_fare_7d, 9) AS VARCHAR), 'NULL') || '|' ||
                            snapshot_id,
                            ',' ORDER BY feature_hour ASC
                        )) AS z_row_md5
                    FROM read_parquet({p})
                    GROUP BY pu_location_id
                )
                SELECT
                    COALESCE(SUM(cnt), 0)::BIGINT,
                    md5(COALESCE(string_agg(
                        CAST(pu_location_id AS VARCHAR) || ':' || z_key_md5,
                        ',' ORDER BY pu_location_id ASC
                    ), '')),
                    md5(COALESCE(string_agg(
                        CAST(pu_location_id AS VARCHAR) || ':' || z_row_md5,
                        ',' ORDER BY pu_location_id ASC
                    ), ''))
                FROM per_zone
                """
            ).fetchone()
            assert row is not None
            return {
                "head_snapshot_id": head["current_snapshot"] if head else None,
                "generation": int(head["generation"]) if head else 0,
                "online_row_count": int(row[0]),
                "online_key_set_digest": str(row[1]),
                "online_ordered_digest": str(row[2]),
            }
        finally:
            con.close()

    def count_rows_for_snapshot(self, snapshot_id: str) -> int:
        if not self.online_parquet.exists():
            return 0
        con = duckdb.connect()
        try:
            p = "'" + self.online_parquet.resolve().as_posix().replace("'", "''") + "'"
            r = con.execute(
                f"SELECT COUNT(*) FROM read_parquet({p}) WHERE snapshot_id = ?",
                [snapshot_id],
            ).fetchone()
            return int(r[0]) if r else 0
        finally:
            con.close()

    def sample_valid_keys(self, limit: int = 1000, seed: int = 2026) -> list[tuple[int, datetime]]:
        if not self.online_parquet.exists():
            return []
        con = duckdb.connect()
        try:
            con.execute("SET TimeZone='UTC'")
            p = "'" + self.online_parquet.resolve().as_posix().replace("'", "''") + "'"
            rows = con.execute(
                f"""
                SELECT pu_location_id, feature_hour
                FROM read_parquet({p})
                ORDER BY md5(CAST(pu_location_id AS VARCHAR) || ':' || CAST(epoch(feature_hour)::BIGINT AS VARCHAR) || ':{seed}')
                LIMIT {int(limit)}
                """
            ).fetchall()
            return [(int(r[0]), r[1].astimezone(UTC)) for r in rows]
        finally:
            con.close()


def create_feature_store(settings: Settings, mode: str) -> FeatureStore:
    """Instantiate PostgreSQL 18 store when LAKE_DATABASE_URL is configured, else mode-isolated LocalFile store."""
    if settings.database_url:
        return PostgresFeatureStore(
            dsn=settings.database_url,
            schema=settings.pg_schema,
            readonly_dsn=settings.readonly_database_url,
            minconn=settings.api_pool_min,
            maxconn=settings.api_pool_max,
        )
    return LocalFileFeatureStore(settings.warehouse_dir / mode / "_local_store")
