"""Real PostgreSQL 18 integration tests (runs automatically when LAKE_DATABASE_URL is configured)."""

from __future__ import annotations

import os
import uuid
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest
from fastapi.testclient import TestClient

from lake.api.app import create_app
from lake.config import Settings
from lake.features.store import ConcurrencyConflictError, PostgresFeatureStore
from lake.orchestration.pipeline import LakehousePipeline

PG_URL = os.getenv("LAKE_DATABASE_URL")


@pytest.mark.skipif(not PG_URL, reason="LAKE_DATABASE_URL not set; skipping real PostgreSQL 18 integration tests")
def test_postgres_18_full_lifecycle(tmp_path: Path) -> None:
    assert PG_URL is not None
    test_schema = f"fs_test_{uuid.uuid4().hex[:8]}"
    project_root = Path(__file__).resolve().parents[1]
    settings = Settings(
        project_root=project_root,
        source_dir=tmp_path / "source",
        warehouse_dir=tmp_path / "warehouse",
        work_dir=tmp_path / "work",
        artifacts_dir=tmp_path / "artifacts",
        sql_dir=project_root / "sql",
        portal_dir=tmp_path / "portal",
        database_url=PG_URL,
        readonly_database_url=PG_URL,
        pg_schema=test_schema,
        default_mode="demo",
        api_pool_min=1,
        api_pool_max=4,
    )
    store = PostgresFeatureStore(dsn=PG_URL, schema=test_schema, minconn=1, maxconn=4)
    try:
        store.migrate(settings.sql_dir / "001_postgres_schema.sql")
        pipe = LakehousePipeline(settings=settings, mode="demo", store=store)

        # 1. First publish with 100% in-transaction FULL OUTER JOIN Parity
        r1 = pipe.run_batch()
        assert r1["status"] == "succeeded"
        assert r1["publish_result"]["parity"]["zero_drift"] is True
        snap1 = r1["snapshot_id"]

        # 2. Idempotent re-run of identical batch must preserve snapshot identity and update 0 rows & timestamps!
        with closing(psycopg2.connect(PG_URL)) as check_conn, check_conn.cursor() as check_cur:
            check_cur.execute(f"SELECT MAX(updated_at) FROM {test_schema}.zone_online_features")
            max_updated_before = check_cur.fetchone()[0]

        r1_again = pipe.run_batch()
        assert r1_again["status"] == "succeeded"
        assert r1_again["snapshot_id"] == snap1
        assert r1_again["publish_result"]["upserted_rows"] == 0
        assert r1_again["publish_result"]["deleted_rows"] == 0
        assert r1_again["publish_result"]["generation"] == r1["publish_result"]["generation"]

        with closing(psycopg2.connect(PG_URL)) as check_conn, check_conn.cursor() as check_cur:
            check_cur.execute(f"SELECT MAX(updated_at) FROM {test_schema}.zone_online_features")
            max_updated_after = check_cur.fetchone()[0]
        assert max_updated_after == max_updated_before

        # 3. Fault injection drill (March corruption + pre-commit rollback) -> zero contamination!
        drill = pipe.run_fault_injection_drill()
        assert drill["zero_contamination"] is True

        # 4. Concurrent publish conflict check
        snap1_dir = settings.warehouse_dir / "demo" / snap1
        off_pq = snap1_dir / "offline" / "offline_pit_features.parquet"
        with pytest.raises(ConcurrencyConflictError):
            store.publish_snapshot_atomic(
                mode="demo",
                snapshot_id="snap_stale_writer",
                parent_snapshot_id="snap_wrong_parent",
                expected_generation=999,
                batch_id="stale",
                manifest_sha256="abc",
                rule_version="v1.0.0",
                event_start_ts=None,
                event_end_ts=None,
                offline_parquet=off_pq,
                online_candidate_parquet=off_pq,
                expected_grid_size=r1["publish_result"]["staged_rows"],
                snapshot_metadata={},
            )

        # 5. FastAPI serving over real PostgreSQL 18 connection pool
        app = create_app(settings=settings, store=store, mode="demo")
        client = TestClient(app)
        assert client.get("/healthz").status_code == 200
        resp = client.post(
            "/v1/features/online",
            json={"request_id": "pg1", "pu_location_id": 132, "event_ts": "2024-02-15T12:15:00Z"},
        )
        assert resp.status_code == 200
        assert resp.json()["items"][0]["hit"] is True
    finally:
        store.close()
        conn = psycopg2.connect(PG_URL)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {test_schema} CASCADE")
        conn.close()
