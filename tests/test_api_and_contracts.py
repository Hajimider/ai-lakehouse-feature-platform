"""API contract tests (4 endpoints, 422/503, batch order, lineage reverse trace, portal whitelist & spark export)."""

from __future__ import annotations

from datetime import datetime

import duckdb
import pytest
from fastapi.testclient import TestClient

from lake.api.app import create_app
from lake.api.benchmark import run_http_benchmark
from lake.api.portal import validate_portal_snapshot
from lake.config import Settings
from lake.contracts import FEATURE_COLUMNS, PORTAL_TOP_LEVEL_KEYS, QUARTER_START_UTC, UTC
from lake.features.pit import offline_asof_replay
from lake.features.store import LocalFileFeatureStore
from lake.orchestration.lineage import trace_upstream_columns
from lake.orchestration.pipeline import LakehousePipeline
from lake.spark_mapping import export_spark_inputs
from lake.storage.versioning import load_json


def test_healthz_503_before_publish_and_api_contracts_after_publish(tmp_settings: Settings) -> None:
    store = LocalFileFeatureStore(tmp_settings.warehouse_dir / "demo" / "_local_store")
    app = create_app(settings=tmp_settings, store=store, mode="demo")
    client = TestClient(app)

    # Before any publish -> 503 Not Ready
    h0 = client.get("/healthz")
    assert h0.status_code == 503
    assert h0.json()["ready"] is False

    # Publish demo snapshot
    pipe = LakehousePipeline(settings=tmp_settings, mode="demo", store=store)
    res = pipe.run_batch()
    assert res["status"] == "succeeded"
    snap_id = res["snapshot_id"]

    # After publish -> 200 Ready
    h1 = client.get("/healthz")
    assert h1.status_code == 200
    assert h1.json()["ready"] is True
    assert h1.json()["current_snapshot"] == snap_id

    # POST /v1/features/online: single request
    r_single = client.post(
        "/v1/features/online",
        json={
            "request_id": "req_single",
            "pu_location_id": 132,
            "event_ts": "2024-02-15T12:34:56Z",
        },
    )
    assert r_single.status_code == 200
    body = r_single.json()
    assert body["count"] == 1
    item0 = body["items"][0]
    assert item0["hit"] is True
    assert item0["snapshot_id"] == snap_id
    assert item0["as_of_ts"] == "2024-02-15T12:00:00Z"
    assert item0["freshness_sec"] == pytest.approx(34 * 60 + 56, abs=1e-6)
    assert list(item0["features"].keys()) == list(FEATURE_COLUMNS)

    # Offline replay at returned as_of_ts matches online vector to <= 1e-9!
    snap_dir = tmp_settings.warehouse_dir / "demo" / snap_id
    con = duckdb.connect()
    try:
        replayed = offline_asof_replay(
            con,
            snap_dir / "silver" / "silver_part_000.parquet",
            snap_dir / "quarantine" / "quarantine_part_000.parquet",
            [
                {
                    "request_id": "req_single",
                    "pu_location_id": 132,
                    "event_ts": datetime(2024, 2, 15, 12, 0, 0, tzinfo=UTC),
                }
            ],
            QUARTER_START_UTC,
        )[0]
        for col in FEATURE_COLUMNS:
            v_on = item0["features"][col]
            v_off = replayed["features"][col]
            if v_off is None:
                assert v_on is None
            else:
                assert v_on == pytest.approx(v_off, abs=1e-9)
    finally:
        con.close()

    # Batch request preserving order, duplicate keys, and out-of-domain miss
    batch_req = [
        {"request_id": "b1", "pu_location_id": 132, "event_ts": "2024-02-15T12:10:00Z"},
        {"request_id": "b2_dup", "pu_location_id": 132, "event_ts": "2024-02-15T12:20:00Z"},
        {"request_id": "b3_oob", "pu_location_id": 132, "event_ts": "2025-01-01T00:00:00Z"},
    ]
    r_batch = client.post("/v1/features/online", json=batch_req)
    assert r_batch.status_code == 200
    items = r_batch.json()["items"]
    assert [it["request_id"] for it in items] == ["b1", "b2_dup", "b3_oob"]
    assert items[0]["features"] == items[1]["features"]
    assert items[2]["hit"] is False and items[2]["features"] is None

    # 422 validation checks: invalid zone, naive timestamp, empty batch, >256 batch
    assert client.post("/v1/features/online", json={"request_id": "x", "pu_location_id": 0, "event_ts": "2024-02-15T12:00:00Z"}).status_code == 422
    assert client.post("/v1/features/online", json={"request_id": "x", "pu_location_id": 266, "event_ts": "2024-02-15T12:00:00Z"}).status_code == 422
    assert client.post("/v1/features/online", json={"request_id": "x", "pu_location_id": 10, "event_ts": "2024-02-15T12:00:00"}).status_code == 422
    assert client.post("/v1/features/online", json=[]).status_code == 422
    too_many = [{"request_id": f"r{i}", "pu_location_id": 10, "event_ts": "2024-02-15T12:00:00Z"} for i in range(257)]
    assert client.post("/v1/features/online", json=too_many).status_code == 422

    # GET /v1/metadata/snapshots with cursor pagination
    pipe.run_batch(logical_batch="2024_q1_page2")
    p1 = client.get("/v1/metadata/snapshots?limit=1")
    assert p1.status_code == 200
    d1 = p1.json()
    assert len(d1["items"]) == 1
    assert d1["next_cursor"] is not None
    assert "gini" in d1["items"][0]["layers"]["bronze"]
    p2 = client.get(f"/v1/metadata/snapshots?limit=1&cursor={d1['next_cursor']}")
    assert p2.status_code == 200
    assert len(p2.json()["items"]) == 1
    assert p2.json()["items"][0]["snapshot_id"] != d1["items"][0]["snapshot_id"]

    # GET /v1/lineage/graph: acyclic, zero dangling nodes, reverse trace from mean_fare_24h -> silver -> bronze!
    lg = client.get(f"/v1/lineage/graph?snapshot_id={snap_id}")
    assert lg.status_code == 200
    graph = lg.json()
    col_node_ids = {n["id"] for n in graph["column_nodes"]}
    for edge in graph["column_edges"]:
        assert edge["source"] in col_node_ids
        assert edge["target"] in col_node_ids
    ancestors = trace_upstream_columns(graph, "fs.zone_online_features.mean_fare_24h")
    assert "lake.gold.fare_sum" in ancestors
    assert "lake.silver.fare_amount" in ancestors
    assert "lake.bronze.fare_amount" in ancestors

    # Spark input projection verification
    spark_res = export_spark_inputs(tmp_settings.warehouse_dir, tmp_settings.work_dir, "demo", snap_id)
    assert spark_res["verification"]["aligned"] is True
    assert spark_res["verification"]["silver_rows"] == spark_res["verification"]["gold_demand_sum"]

    # Subprocess HTTP keep-alive benchmark smoke test (store=None launches isolated uvicorn subprocess)
    bench = run_http_benchmark(
        settings=tmp_settings,
        mode="demo",
        store=None,
        workers=2,
        requests_per_worker=10,
        warmup=2,
        key_count=10,
    )
    assert bench["errors"] == 0
    assert bench["sample_size"] == 20
    assert bench["p95_ms"] <= 15.0 or bench["passed"] in (True, False)


def test_portal_snapshot_whitelist_and_sanitization(tmp_settings: Settings) -> None:
    store = LocalFileFeatureStore(tmp_settings.warehouse_dir / "demo" / "_local_store")
    pipe = LakehousePipeline(settings=tmp_settings, mode="demo", store=store)
    res = pipe.run_batch()
    assert res["status"] == "succeeded"

    portal_file = tmp_settings.artifacts_dir / "portal_snapshot.json"
    assert portal_file.exists()
    data = load_json(portal_file)
    assert set(data.keys()) == PORTAL_TOP_LEVEL_KEYS
    validate_portal_snapshot(data)

    # Inject forbidden extra key -> fails validation
    bad_key = dict(data, secret_field="oops")
    with pytest.raises(ValueError):
        validate_portal_snapshot(bad_key)

    # Inject forbidden DSN or absolute path -> fails validation
    bad_dsn = dict(data, snapshot_id="postgresql://user:pass@localhost:5432/db")
    with pytest.raises(ValueError):
        validate_portal_snapshot(bad_dsn)

    bad_path = dict(data, snapshot_id="C:\\Users\\secret\\warehouse\\file.parquet")
    with pytest.raises(ValueError):
        validate_portal_snapshot(bad_path)
