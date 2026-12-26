"""FastAPI application for online feature serving, snapshot metadata, and lineage graph."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any

from fastapi import Body, FastAPI, HTTPException, Query, Response
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import ValidationError

from lake.api.schemas import OnlineFeatureRequestItem
from lake.config import Settings, load_settings
from lake.contracts import MAX_ONLINE_BATCH_SIZE
from lake.features.store import FeatureStore, create_feature_store
from lake.orchestration.lineage import build_lineage_graph
from lake.storage.versioning import load_json


def _manifest_readable(settings: Settings, mode: str | None, snapshot_id: str | None) -> bool:
    if not mode or not snapshot_id:
        return False
    manifest_path = settings.warehouse_dir / mode / snapshot_id / "manifest.json"
    if not manifest_path.exists():
        return False
    try:
        data = load_json(manifest_path)
        return data.get("snapshot_id") == snapshot_id
    except Exception:  # noqa: BLE001
        return False


def create_app(
    settings: Settings | None = None,
    store: FeatureStore | None = None,
    mode: str | None = None,
) -> FastAPI:
    cfg = settings or load_settings()
    active_mode = mode or cfg.default_mode
    active_store = store or create_feature_store(cfg, active_mode)
    owns_store = store is None

    app = FastAPI(
        title="AI Lakehouse Feature Platform API",
        version="0.1.0",
    )
    app.state.settings = cfg
    app.state.store = active_store
    app.state.mode = active_mode

    @app.on_event("shutdown")
    def _shutdown() -> None:
        if owns_store:
            active_store.close()

    @app.get("/healthz")
    def healthz() -> JSONResponse:
        hc = active_store.health_check()
        head = hc.get("release_head")
        db_ok = bool(hc.get("db_ok"))
        snap_id = head["current_snapshot"] if head else None
        head_mode = head["mode"] if head else active_mode
        manifest_ok = _manifest_readable(cfg, head_mode, snap_id)
        ready = db_ok and snap_id is not None and manifest_ok
        body = {
            "status": "ready" if ready else "not_ready",
            "ready": ready,
            "backend": hc.get("backend", "unknown"),
            "db_ok": db_ok,
            "manifest_readable": manifest_ok,
            "mode": head_mode if head else None,
            "current_snapshot": snap_id,
            "generation": head["generation"] if head else None,
        }
        return JSONResponse(
            content=body,
            status_code=200 if ready else 503,
            headers={"Cache-Control": "no-store"},
        )

    @app.post("/v1/features/online")
    def post_online_features(
        response: Response,
        payload: Annotated[Any, Body(...)],
    ) -> dict[str, Any]:
        response.headers["Cache-Control"] = "no-store"

        # Accept either a single request dict or a 1..256 element list of request dicts
        is_single = isinstance(payload, dict)
        raw_items: list[Any]
        if is_single:
            raw_items = [payload]
        elif isinstance(payload, list):
            if len(payload) == 0 or len(payload) > MAX_ONLINE_BATCH_SIZE:
                raise HTTPException(
                    status_code=422,
                    detail=f"Batch size must be between 1 and {MAX_ONLINE_BATCH_SIZE}, got {len(payload)}",
                )
            raw_items = payload
        else:
            raise HTTPException(
                status_code=422,
                detail="Request body must be a JSON object or a non-empty array of 1..256 objects",
            )

        validated: list[dict[str, Any]] = []
        for idx, item in enumerate(raw_items):
            try:
                parsed = OnlineFeatureRequestItem.model_validate(item)
            except ValidationError as exc:
                raise HTTPException(
                    status_code=422,
                    detail={"index": idx, "errors": json.loads(exc.json())},
                ) from exc
            validated.append(
                {
                    "request_id": parsed.request_id,
                    "pu_location_id": parsed.pu_location_id,
                    "event_ts": parsed.event_ts,
                }
            )

        head, results = active_store.fetch_online_batch(validated)
        if head is None:
            raise HTTPException(status_code=503, detail="No published snapshot available")

        return {
            "snapshot_id": head["current_snapshot"],
            "count": len(results),
            "items": results,
        }

    @app.get("/v1/metadata/snapshots")
    def get_metadata_snapshots(
        limit: int = Query(default=20, ge=1, le=100),
        cursor: str | None = Query(default=None),
    ) -> dict[str, Any]:
        page = active_store.list_snapshots(limit=limit, cursor=cursor)
        enriched: list[dict[str, Any]] = []
        for item in page["items"]:
            snap_id = item["snapshot_id"]
            snap_mode = item["mode"]
            meta = item.get("metadata") or {}
            layer_stats = meta.get("layer_summaries")

            # Fallback to reading immutable manifest on disk if metadata omitted layer_summaries
            if not layer_stats:
                mpath = cfg.warehouse_dir / snap_mode / snap_id / "manifest.json"
                if mpath.exists():
                    layer_stats = load_json(mpath).get("layer_summaries", {})
                else:
                    layer_stats = {}

            audits = active_store.get_dq_audit_logs(snapshot_id=snap_id, limit=50)
            rollbacks = [
                a for a in audits if a["rule_id"] in ("ROLLBACK", "HISTORICAL_RESTORE", "ROLLBACK_CONFLICT")
            ]
            enriched.append(
                {
                    "snapshot_id": snap_id,
                    "mode": snap_mode,
                    "parent_snapshot_id": item["parent_snapshot_id"],
                    "batch_id": item["batch_id"],
                    "rule_version": item["rule_version"],
                    "status": item["status"],
                    "published_at": item["published_at"],
                    "event_start_ts": item["event_start_ts"],
                    "event_end_ts": item["event_end_ts"],
                    "coverage_zone_hours": item["coverage_zone_hours"],
                    "layers": layer_stats,
                    "dq": meta.get("dq", {}),
                    "quarantine_rows": (layer_stats.get("quarantine") or {}).get("output_rows", 0),
                    "parity": meta.get("parity", {}),
                    "rollbacks": rollbacks,
                }
            )
        return {"items": enriched, "next_cursor": page["next_cursor"]}

    @app.get("/v1/lineage/graph")
    def get_lineage_graph(
        snapshot_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        target_snap = snapshot_id
        if target_snap is None:
            head = active_store.get_release_head()
            target_snap = head["current_snapshot"] if head else None
        runs = active_store.get_lineage_runs(snapshot_id=target_snap)
        return build_lineage_graph(target_snap, runs)

    # Auto-mount static portal at `/` if portal/index.html exists
    portal_index: Path = cfg.portal_dir / "index.html"
    if portal_index.exists():
        app.mount("/", StaticFiles(directory=str(cfg.portal_dir), html=True), name="portal")

    return app
