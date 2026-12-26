"""End-to-end Lakehouse & Feature Platform pipeline, fault-injection drill, and snapshot restore."""

from __future__ import annotations

import hashlib
import json
import shutil
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from lake.api.portal import build_sanitized_portal_snapshot, export_portal_snapshot
from lake.config import Settings
from lake.contracts import (
    CODE_VERSION,
    DEFAULT_DQ_THRESHOLDS,
    DEMO_SEED,
    NUM_ZONES,
    QUARTER_END_UTC,
    QUARTER_START_UTC,
    DQThresholds,
)
from lake.features.parity import run_parquet_parity_check
from lake.features.pit import (
    compute_hourly_features_independent_offline,
    materialize_hourly_features_accelerated,
)
from lake.features.store import (
    FeatureStore,
    create_feature_store,
)
from lake.ingest.batch_identity import compute_batch_id
from lake.ingest.demo import generate_demo_dataset
from lake.ingest.source import DiscoveryReport, discover_source_files
from lake.orchestration.dag import (
    DAGExecutionResult,
    DAGNode,
    QualityGateFailedError,
    ReentrantDAGRunner,
    build_default_edges_map,
)
from lake.quality.baseline import resolve_baseline
from lake.quality.rules import DQReport, evaluate_dq_on_bronze
from lake.storage.layers import (
    build_gold_layer,
    classify_bronze_to_silver_quarantine,
    compute_gold_ordered_digest,
    materialize_bronze,
)
from lake.storage.versioning import (
    atomic_publish_dir,
    atomic_write_json,
    build_layer_manifest,
    build_root_manifest,
    collect_parquet_file_entries,
    compute_schema_digest,
    compute_snapshot_id,
    load_json,
    verify_manifest_files,
)
from lake.time_utils import format_utc_iso


class LakehousePipeline:
    """Orchestrates the 10-node DAG from raw Parquet discovery through atomic online publish."""

    def __init__(
        self,
        settings: Settings,
        mode: str = "demo",
        store: FeatureStore | None = None,
        thresholds: DQThresholds = DEFAULT_DQ_THRESHOLDS,
    ) -> None:
        self.settings = settings
        self.mode = mode
        self.store = store or create_feature_store(settings, mode)
        self._owns_store = store is None
        self.thresholds = thresholds
        self.checkpoint_store: dict[str, dict[str, Any]] = {}

    def close(self) -> None:
        if self._owns_store:
            self.store.close()

    def _mode_warehouse(self) -> Path:
        p = self.settings.warehouse_dir / self.mode
        p.mkdir(parents=True, exist_ok=True)
        return p

    def _latest_json_path(self) -> Path:
        return self._mode_warehouse() / "latest.json"

    def _load_previous_baseline(self, parent_snapshot_id: str | None) -> dict[str, Any] | None:
        if not parent_snapshot_id:
            return None
        mpath = self._mode_warehouse() / parent_snapshot_id / "manifest.json"
        if not mpath.exists():
            return None
        data = load_json(mpath)
        return data.get("dq_baseline")

    def build_dag_runner(
        self,
        *,
        source_dir: Path,
        logical_batch: str = "2024_q1",
        enforce_full_baseline: bool = True,
        inject_pre_commit_error: bool = False,
        wall_clock_tz: str = "America/New_York",
        quarter_start_utc: datetime = QUARTER_START_UTC,
        quarter_end_utc: datetime = QUARTER_END_UTC,
    ) -> ReentrantDAGRunner:
        edges_map = build_default_edges_map()
        pipeline = self

        def _node_discover(ctx: dict[str, Any]) -> dict[str, Any]:
            disc: DiscoveryReport = discover_source_files(
                source_dir,
                mode=pipeline.mode,
                enforce_full_baseline=enforce_full_baseline,
            )
            input_digests = [(f.relative_path, f.sha256) for f in disc.files]
            batch_id = compute_batch_id(
                mode=pipeline.mode,
                input_digests=input_digests,
                logical_batch=logical_batch,
                code_version=CODE_VERSION,
                params={
                    "mode": pipeline.mode,
                    "wall_clock_tz": wall_clock_tz,
                    "quarter_start": format_utc_iso(quarter_start_utc),
                    "quarter_end": format_utc_iso(quarter_end_utc),
                },
                rule_digest=pipeline.thresholds.digest(),
            )
            head = pipeline.store.get_release_head()
            last_good = head["current_snapshot"] if head else None
            last_gen = int(head["generation"]) if head else 0
            parent_snap = last_good
            if last_good is not None:
                head_snap = pipeline.store.get_snapshot(last_good)
                if head_snap is None:
                    mpath = pipeline._mode_warehouse() / last_good / "manifest.json"
                    if mpath.exists():
                        head_snap = load_json(mpath)
                if head_snap is not None and head_snap.get("batch_id") == batch_id:
                    # Idempotent replay of the exact same batch preserves parent & snapshot identity
                    parent_snap = head_snap.get("parent_snapshot_id")

            staging_root = pipeline._mode_warehouse() / f".staging_{uuid.uuid4().hex[:10]}"
            staging_root.mkdir(parents=True, exist_ok=True)
            return {
                "context_updates": {
                    "discovery": disc,
                    "batch_id": batch_id,
                    "parent_snapshot_id": parent_snap,
                    "last_good_snapshot_id": last_good,
                    "expected_generation": last_gen,
                    "staging_root": staging_root,
                    "source_dir": source_dir,
                },
                "digest_payload": {
                    "batch_id": batch_id,
                    "total_files": disc.total_files,
                    "total_rows": disc.total_rows,
                    "baseline_verified": disc.baseline_verified,
                },
            }

        def _node_bronze(ctx: dict[str, Any]) -> dict[str, Any]:
            disc: DiscoveryReport = ctx["discovery"]
            if disc.parse_errors:
                # Defer to quality node so DQ05 & unparseable audit are recorded cleanly
                return {
                    "context_updates": {"bronze_stats": None, "bronze_path": None},
                    "digest_payload": {"parse_errors": disc.parse_errors},
                }
            if not disc.baseline_verified:
                raise QualityGateFailedError(
                    f"Source baseline verification failed: {disc.baseline_error}",
                    dq_report={"baseline_error": disc.baseline_error},
                )
            staging_root: Path = ctx["staging_root"]
            bronze_dir = staging_root / "bronze"
            con = duckdb.connect()
            try:
                stats = materialize_bronze(
                    con=con,
                    source_dir=ctx["source_dir"],
                    files=disc.files,
                    batch_id=ctx["batch_id"],
                    bronze_dir=bronze_dir,
                )
            finally:
                con.close()
            return {
                "context_updates": {
                    "bronze_stats": stats,
                    "bronze_path": stats["output_path"],
                },
                "digest_payload": {"bronze_rows": stats["bronze_rows"], "distinct_keys": stats["distinct_keys"]},
            }

        def _node_classify(ctx: dict[str, Any]) -> dict[str, Any]:
            bronze_path: Path | None = ctx.get("bronze_path")
            if bronze_path is None:
                return {"context_updates": {"classify_stats": None}, "digest_payload": {"skipped": True}}
            staging_root: Path = ctx["staging_root"]
            con = duckdb.connect()
            try:
                stats = classify_bronze_to_silver_quarantine(
                    con=con,
                    bronze_glob=bronze_path,
                    silver_dir=staging_root / "silver",
                    quarantine_dir=staging_root / "quarantine",
                    quarter_start_utc=quarter_start_utc,
                    quarter_end_utc=quarter_end_utc,
                    wall_clock_tz=wall_clock_tz,
                )
            finally:
                con.close()
            return {
                "context_updates": {
                    "classify_stats": stats,
                    "silver_path": stats["silver_path"],
                    "quarantine_path": stats["quarantine_path"],
                },
                "digest_payload": {
                    "silver_rows": stats["silver_rows"],
                    "quarantine_rows": stats["quarantine_rows"],
                    "conservation_verified": stats["conservation_verified"],
                },
            }

        def _node_quality(ctx: dict[str, Any]) -> dict[str, Any]:
            disc: DiscoveryReport = ctx["discovery"]
            prev_base = pipeline._load_previous_baseline(ctx.get("parent_snapshot_id"))
            baseline = resolve_baseline(pipeline.mode, prev_base)
            con = duckdb.connect()
            try:
                dq_report: DQReport = evaluate_dq_on_bronze(
                    con=con,
                    bronze_glob=ctx.get("bronze_path"),
                    discovery=disc,
                    baseline=baseline,
                    thresholds=pipeline.thresholds,
                    quarter_start_utc=quarter_start_utc,
                    quarter_end_utc=quarter_end_utc,
                    wall_clock_tz=wall_clock_tz,
                )
            finally:
                con.close()

            # Compute candidate snapshot_id deterministically once Silver/Quarantine/DQ are ready
            classify_stats = ctx.get("classify_stats") or {}
            logical_digest = hashlib.sha256(
                json.dumps(
                    {
                        "batch_id": ctx["batch_id"],
                        "silver_rows": classify_stats.get("silver_rows", 0),
                        "quarantine_rows": classify_stats.get("quarantine_rows", 0),
                        "rule_version": pipeline.thresholds.rule_version,
                    },
                    sort_keys=True,
                ).encode("utf-8")
            ).hexdigest()
            snap_id = compute_snapshot_id(ctx.get("parent_snapshot_id"), ctx["batch_id"], logical_digest)
            ctx["dq_report"] = dq_report
            ctx["snapshot_id"] = snap_id

            # Persist DQ rule audit entries
            audit_rows = [
                {
                    "run_id": ctx["run_id"],
                    "batch_id": ctx["batch_id"],
                    "snapshot_id": snap_id,
                    "rule_id": r.rule_id,
                    "rule_version": dq_report.rule_version,
                    "measured_value": r.measured_value,
                    "threshold": r.threshold,
                    "passed": r.passed,
                    "status": r.status,
                    "evidence": r.evidence,
                    "rollback_from_snapshot_id": None,
                    "rollback_to_snapshot_id": None,
                    "reason": None if r.passed else f"{r.rule_id}_failed",
                }
                for r in dq_report.rules
            ]
            pipeline.store.record_dq_audit(audit_rows)

            if not dq_report.passed:
                # Preserve Quarantine evidence in an isolated failed-batch directory for auditability
                quar_src: Path | None = ctx.get("quarantine_path")
                evidence_dir = pipeline._mode_warehouse() / "_quarantine_evidence" / f"{ctx['run_id']}_{snap_id}"
                evidence_dir.mkdir(parents=True, exist_ok=True)
                if quar_src and quar_src.exists():
                    shutil.copy2(quar_src, evidence_dir / "quarantine.parquet")
                atomic_write_json(evidence_dir / "dq_report.json", dq_report.to_dict())
                ctx["quarantine_evidence_dir"] = evidence_dir
                raise QualityGateFailedError(
                    f"DQ gate failed: {dq_report.failed_rules}",
                    dq_report=dq_report.to_dict(),
                )

            return {
                "context_updates": {
                    "dq_report": dq_report,
                    "snapshot_id": snap_id,
                },
                "digest_payload": {
                    "passed": dq_report.passed,
                    "snapshot_id": snap_id,
                    "passed_count": dq_report.passed_count,
                },
            }

        def _node_gold(ctx: dict[str, Any]) -> dict[str, Any]:
            staging_root: Path = ctx["staging_root"]
            gold_start = quarter_start_utc.replace(minute=0, second=0, microsecond=0)
            gold_end = (quarter_end_utc - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
            con = duckdb.connect()
            try:
                stats = build_gold_layer(
                    con=con,
                    silver_glob=ctx["silver_path"],
                    quarantine_glob=ctx["quarantine_path"],
                    gold_dir=staging_root / "gold",
                    snapshot_id=ctx["snapshot_id"],
                    grid_start_hour_utc=gold_start,
                    grid_end_hour_utc=gold_end,
                )
            finally:
                con.close()
            return {
                "context_updates": {
                    "gold_stats": stats,
                    "gold_path": stats["gold_path"],
                    "gold_start_hour": gold_start,
                    "gold_end_hour": gold_end,
                },
                "digest_payload": {
                    "gold_rows": stats["gold_rows"],
                    "gold_demand_sum": stats["gold_demand_sum"],
                    "gold_ordered_digest": stats["gold_ordered_digest"],
                },
            }

        def _node_offline(ctx: dict[str, Any]) -> dict[str, Any]:
            staging_root: Path = ctx["staging_root"]
            feat_start = quarter_start_utc.replace(minute=0, second=0, microsecond=0)
            feat_end = quarter_end_utc.replace(minute=0, second=0, microsecond=0)
            n_hours = int((feat_end - feat_start).total_seconds() // 3600) + 1
            expected_grid = NUM_ZONES * n_hours

            offline_out = staging_root / "offline" / "offline_pit_features.parquet"
            con = duckdb.connect()
            try:
                off_stats = compute_hourly_features_independent_offline(
                    con=con,
                    silver_glob=ctx["silver_path"],
                    quarantine_glob=ctx["quarantine_path"],
                    out_path=offline_out,
                    snapshot_id=ctx["snapshot_id"],
                    data_origin_ts=quarter_start_utc,
                    grid_start_hour_utc=feat_start,
                    grid_end_hour_utc=feat_end,
                )
            finally:
                con.close()
            return {
                "context_updates": {
                    "offline_path": offline_out,
                    "offline_stats": off_stats,
                    "feature_start_hour": feat_start,
                    "feature_end_hour": feat_end,
                    "expected_grid_size": expected_grid,
                },
                "digest_payload": {"offline_rows": off_stats["rows"], "expected_grid_size": expected_grid},
            }

        def _node_stage_online(ctx: dict[str, Any]) -> dict[str, Any]:
            staging_root: Path = ctx["staging_root"]
            online_cand_out = staging_root / "online_stage" / "online_features_candidate.parquet"
            con = duckdb.connect()
            try:
                on_stats = materialize_hourly_features_accelerated(
                    con=con,
                    silver_glob=ctx["silver_path"],
                    quarantine_glob=ctx["quarantine_path"],
                    out_path=online_cand_out,
                    snapshot_id=ctx["snapshot_id"],
                    data_origin_ts=quarter_start_utc,
                    grid_start_hour_utc=ctx["feature_start_hour"],
                    grid_end_hour_utc=ctx["feature_end_hour"],
                )
            finally:
                con.close()
            return {
                "context_updates": {
                    "online_candidate_path": online_cand_out,
                    "online_stage_stats": on_stats,
                },
                "digest_payload": {"staged_rows": on_stats["rows"]},
            }

        def _node_parity(ctx: dict[str, Any]) -> dict[str, Any]:
            con = duckdb.connect()
            try:
                report = run_parquet_parity_check(
                    con=con,
                    offline_parquet=ctx["offline_path"],
                    online_parquet=ctx["online_candidate_path"],
                    expected_grid_size=ctx["expected_grid_size"],
                    expected_snapshot_id=ctx["snapshot_id"],
                )
            finally:
                con.close()
            if not report.zero_drift:
                raise RuntimeError(
                    f"Pre-publish Parity gate failed: missing={report.missing_keys}, "
                    f"extra={report.extra_keys}, diffs={report.total_diff_cells}, "
                    f"max_err={report.global_max_abs_err}"
                )
            return {
                "context_updates": {"pre_parity_report": report},
                "digest_payload": {
                    "zero_drift": report.zero_drift,
                    "coverage": report.coverage,
                    "global_max_abs_err": report.global_max_abs_err,
                },
            }

        def _node_publish(ctx: dict[str, Any]) -> dict[str, Any]:
            staging_root: Path = ctx["staging_root"]
            snap_id: str = ctx["snapshot_id"]
            parent_snap: str | None = ctx.get("parent_snapshot_id")
            batch_id: str = ctx["batch_id"]
            disc: DiscoveryReport = ctx["discovery"]
            classify_stats: dict[str, Any] = ctx["classify_stats"]
            gold_stats: dict[str, Any] = ctx["gold_stats"]
            dq_report: DQReport = ctx["dq_report"]

            final_snap_dir = pipeline._mode_warehouse() / snap_id
            # Remove staging-only online_stage after reading or keep out of immutable 5-layer tree
            # First write immutable layer manifests inside staging_root using FINAL relative paths!
            # Relative paths are relative to project_root (or warehouse_dir parent).
            base_dir = pipeline.settings.warehouse_dir.parent
            layer_dirs = {
                "bronze": (staging_root / "bronze", disc.total_rows, ctx["bronze_stats"]["bronze_rows"]),
                "silver": (staging_root / "silver", ctx["bronze_stats"]["bronze_rows"], classify_stats["silver_rows"]),
                "quarantine": (staging_root / "quarantine", ctx["bronze_stats"]["bronze_rows"], classify_stats["quarantine_rows"]),
                "gold": (staging_root / "gold", classify_stats["silver_rows"], gold_stats["gold_rows"]),
                "offline": (staging_root / "offline", classify_stats["silver_rows"], ctx["expected_grid_size"]),
            }

            layer_manifest_rels: dict[str, str] = {}
            layer_summaries: dict[str, dict[str, Any]] = {}
            schema_digests: dict[str, str] = {}

            for lname, (ldir, in_rows, out_rows) in layer_dirs.items():
                raw_entries = collect_parquet_file_entries(ldir, staging_root)
                final_entries = []
                for e in raw_entries:
                    final_rel = (
                        Path(pipeline.settings.warehouse_dir.name)
                        / pipeline.mode
                        / snap_id
                        / e["relative_path"]
                    ).as_posix()
                    final_entries.append({**e, "relative_path": final_rel})
                first_pq = next(ldir.glob("*.parquet"))
                s_digest = compute_schema_digest(first_pq)
                schema_digests[lname] = s_digest
                l_manifest = build_layer_manifest(
                    layer=lname,
                    snapshot_id=snap_id,
                    parent_snapshot_id=parent_snap,
                    batch_id=batch_id,
                    rule_version=pipeline.thresholds.rule_version,
                    schema_digest=s_digest,
                    event_start_ts=classify_stats.get("event_start_ts"),
                    event_end_ts=classify_stats.get("event_end_ts"),
                    input_rows=in_rows,
                    output_rows=out_rows,
                    files=final_entries,
                )
                atomic_write_json(ldir / "manifest.json", l_manifest)
                layer_manifest_rels[lname] = (
                    Path(pipeline.settings.warehouse_dir.name)
                    / pipeline.mode
                    / snap_id
                    / lname
                    / "manifest.json"
                ).as_posix()
                layer_summaries[lname] = {
                    "output_rows": l_manifest["output_rows"],
                    "file_count": l_manifest["file_count"],
                    "total_bytes": l_manifest["total_bytes"],
                    "mean_bytes": l_manifest["mean_bytes"],
                    "gini": l_manifest["gini"],
                    "top10_share": l_manifest["top10_share"],
                }

            root_schema_digest = hashlib.sha256(
                json.dumps(schema_digests, sort_keys=True).encode("utf-8")
            ).hexdigest()
            root_manifest = build_root_manifest(
                mode=pipeline.mode,
                snapshot_id=snap_id,
                parent_snapshot_id=parent_snap,
                batch_id=batch_id,
                rule_version=pipeline.thresholds.rule_version,
                schema_digest=root_schema_digest,
                event_start_ts=classify_stats.get("event_start_ts"),
                event_end_ts=classify_stats.get("event_end_ts"),
                layer_manifest_relpaths=layer_manifest_rels,
                layer_summaries=layer_summaries,
                available_ts_proxy=disc.available_ts_proxy,
                extra={
                    "gold_ordered_digest": gold_stats["gold_ordered_digest"],
                    "expected_grid_size": ctx["expected_grid_size"],
                    "dq_baseline": dq_report.candidate_baseline_snapshot,
                    "dq_summary": {
                        "passed": dq_report.passed,
                        "passed_count": dq_report.passed_count,
                        "total_rules": len(dq_report.rules),
                        "failed_rules": dq_report.failed_rules,
                    },
                },
            )
            manifest_sha = atomic_write_json(staging_root / "manifest.json", root_manifest)

            # Atomically publish online table + in-tx full parity + O(1) head pointer switch!
            # NOTE: We publish online BEFORE flipping latest.json so pre-commit failure never exposes candidate!
            snapshot_meta = {
                "layer_summaries": layer_summaries,
                "dq": {
                    "rule_version": dq_report.rule_version,
                    "passed": dq_report.passed,
                    "passed_count": dq_report.passed_count,
                    "total_rules": len(dq_report.rules),
                    "failed_rules": dq_report.failed_rules,
                },
                "parity": ctx["pre_parity_report"].to_dict(),
                "gold_ordered_digest": gold_stats["gold_ordered_digest"],
            }
            pub_res = pipeline.store.publish_snapshot_atomic(
                mode=pipeline.mode,
                snapshot_id=snap_id,
                parent_snapshot_id=parent_snap,
                expected_generation=ctx.get("expected_generation"),
                batch_id=batch_id,
                manifest_sha256=manifest_sha,
                rule_version=pipeline.thresholds.rule_version,
                event_start_ts=classify_stats.get("event_start_ts"),
                event_end_ts=classify_stats.get("event_end_ts"),
                offline_parquet=ctx["offline_path"],
                online_candidate_parquet=ctx["online_candidate_path"],
                expected_grid_size=ctx["expected_grid_size"],
                snapshot_metadata=snapshot_meta,
                inject_pre_commit_error=inject_pre_commit_error,
            )

            # Online transaction committed cleanly -> promote immutable staging dir & verify all files!
            online_stage_dir = staging_root / "online_stage"
            if online_stage_dir.exists():
                shutil.rmtree(online_stage_dir, ignore_errors=True)
            atomic_publish_dir(staging_root, final_snap_dir)

            # Verify immutable manifests from final directory
            for lname in layer_dirs:
                lm = load_json(final_snap_dir / lname / "manifest.json")
                ok, errs = verify_manifest_files(lm, base_dir)
                if not ok:
                    raise RuntimeError(f"Post-publish manifest verification failed for {lname}: {errs}")

            latest_rel = (
                Path(pipeline.settings.warehouse_dir.name)
                / pipeline.mode
                / snap_id
                / "manifest.json"
            ).as_posix()
            atomic_write_json(
                pipeline._latest_json_path(),
                {
                    "mode": pipeline.mode,
                    "snapshot_id": snap_id,
                    "parent_snapshot_id": parent_snap,
                    "generation": pub_res["generation"],
                    "batch_id": batch_id,
                    "manifest_path": latest_rel,
                    "manifest_sha256": manifest_sha,
                },
            )
            return {
                "context_updates": {
                    "publish_result": pub_res,
                    "layer_summaries": layer_summaries,
                    "final_snap_dir": final_snap_dir,
                    "manifest_sha256": manifest_sha,
                },
                "digest_payload": {
                    "snapshot_id": snap_id,
                    "generation": pub_res["generation"],
                    "manifest_sha256": manifest_sha,
                },
            }

        def _node_audit(ctx: dict[str, Any]) -> dict[str, Any]:
            # Export sanitized artifacts/portal_snapshot.json (benchmark remains null until benchmark runs)
            dq_report: DQReport = ctx["dq_report"]
            pub_res: dict[str, Any] = ctx["publish_result"]
            dq_dict = dq_report.to_dict()
            dq_dict["quarantine_rows"] = ctx["classify_stats"]["quarantine_rows"]
            dq_dict["rollback_status"] = "not_triggered"
            dq_dict["fault_injection_verified"] = False
            dq_dict["zero_contamination"] = None

            portal_payload = build_sanitized_portal_snapshot(
                mode=pipeline.mode,
                snapshot_id=ctx["snapshot_id"],
                layer_summaries=ctx["layer_summaries"],
                dq_summary=dq_dict,
                parity_summary=pub_res["parity"],
                benchmark_summary=None,
            )
            portal_path = pipeline.settings.artifacts_dir / "portal_snapshot.json"
            export_portal_snapshot(portal_path, portal_payload)
            return {
                "context_updates": {"portal_snapshot": portal_payload},
                "digest_payload": {"portal_snapshot_id": ctx["snapshot_id"]},
            }

        def _rollback_handler(ctx: dict[str, Any], exc: Exception) -> dict[str, Any]:
            # Clean up uncommitted staging directory so failed candidate is never visible
            staging_root: Path | None = ctx.get("staging_root")
            if staging_root and staging_root.exists():
                shutil.rmtree(staging_root, ignore_errors=True)
            rb = pipeline.store.rollback_to_snapshot(
                target_snapshot_id=ctx.get("last_good_snapshot_id"),
                expected_generation=ctx.get("expected_generation"),
                reason=f"{type(exc).__name__}: {exc}",
                run_id=ctx["run_id"],
                batch_id=str(ctx.get("batch_id", "unknown")),
                rule_version=pipeline.thresholds.rule_version,
            )
            return rb

        def _verify_path_exists(*keys: str):
            def _check(_ctx: dict[str, Any], out: dict[str, Any]) -> bool:
                updates = out.get("context_updates", {})
                for k in keys:
                    p = updates.get(k)
                    if not p or not Path(p).exists():
                        return False
                return True

            return _check

        def _verify_quality(ctx: dict[str, Any], out: dict[str, Any]) -> bool:
            bp = ctx.get("bronze_path")
            dq_rep = out.get("context_updates", {}).get("dq_report")
            return bool(bp and Path(bp).exists() and dq_rep is not None and dq_rep.passed)

        def _verify_parity(ctx: dict[str, Any], out: dict[str, Any]) -> bool:
            op = ctx.get("offline_path")
            onp = ctx.get("online_candidate_path")
            rep = out.get("context_updates", {}).get("pre_parity_report")
            return bool(op and Path(op).exists() and onp and Path(onp).exists() and rep is not None and rep.zero_drift)

        def _never_skip(_ctx: dict[str, Any], _out: dict[str, Any]) -> bool:
            return False

        nodes = {
            "discover": DAGNode("discover", _node_discover, depends_on=edges_map["discover"], source_tables=("source.nyc_tlc_parquet",), target_tables=("lake.discovery_manifest",), verifier=_never_skip),
            "bronze": DAGNode("bronze", _node_bronze, depends_on=edges_map["bronze"], source_tables=("source.nyc_tlc_parquet",), target_tables=("lake.bronze",), verifier=_verify_path_exists("bronze_path")),
            "classify": DAGNode("classify", _node_classify, depends_on=edges_map["classify"], source_tables=("lake.bronze",), target_tables=("lake.silver", "lake.quarantine"), verifier=_verify_path_exists("silver_path", "quarantine_path")),
            "quality": DAGNode("quality", _node_quality, depends_on=edges_map["quality"], source_tables=("lake.bronze",), target_tables=("fs.dq_audit_log",), verifier=_verify_quality),
            "gold": DAGNode("gold", _node_gold, depends_on=edges_map["gold"], source_tables=("lake.silver", "lake.quarantine"), target_tables=("lake.gold",), verifier=_verify_path_exists("gold_path")),
            "offline": DAGNode("offline", _node_offline, depends_on=edges_map["offline"], source_tables=("lake.silver", "lake.quarantine"), target_tables=("lake.offline_pit_features",), verifier=_verify_path_exists("offline_path")),
            "stage_online": DAGNode("stage_online", _node_stage_online, depends_on=edges_map["stage_online"], source_tables=("lake.silver", "lake.quarantine"), target_tables=("lake.online_stage",), verifier=_verify_path_exists("online_candidate_path")),
            "parity": DAGNode("parity", _node_parity, depends_on=edges_map["parity"], source_tables=("lake.offline_pit_features", "lake.online_stage"), target_tables=("lake.parity_report",), verifier=_verify_parity),
            "publish": DAGNode("publish", _node_publish, depends_on=edges_map["publish"], source_tables=("lake.offline_pit_features", "lake.online_stage"), target_tables=("fs.zone_online_features", "fs.feature_snapshots", "fs.release_head"), verifier=_never_skip),
            "audit": DAGNode("audit", _node_audit, depends_on=edges_map["audit"], source_tables=("fs.feature_snapshots", "fs.dq_audit_log"), target_tables=("artifacts.portal_snapshot",), verifier=_never_skip),
        }
        return ReentrantDAGRunner(
            nodes=nodes,
            rollback_handler=_rollback_handler,
            checkpoint_store=self.checkpoint_store,
        )

    def run_batch(
        self,
        source_dir: Path | None = None,
        logical_batch: str = "2024_q1",
        enforce_full_baseline: bool = True,
        inject_pre_commit_error: bool = False,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        if source_dir is None:
            if self.mode == "demo":
                demo_src = self.settings.work_dir / "demo_source"
                generate_demo_dataset(demo_src, seed=DEMO_SEED)
                src = demo_src
            else:
                src = self.settings.source_dir
        else:
            src = source_dir

        runner = self.build_dag_runner(
            source_dir=src,
            logical_batch=logical_batch,
            enforce_full_baseline=enforce_full_baseline,
            inject_pre_commit_error=inject_pre_commit_error,
        )
        res: DAGExecutionResult = runner.run(initial_context={"input_seed": f"{self.mode}:{logical_batch}"})
        elapsed = time.perf_counter() - t0

        # Persist all DAG attempt logs to lineage_runs
        lineage_records = [
            {
                "run_id": a.run_id,
                "node_name": a.node_name,
                "attempt": a.attempt,
                "batch_id": a.batch_id,
                "snapshot_id": res.context.get("snapshot_id") if res.status == "succeeded" else a.snapshot_id,
                "status": a.status,
                "started_at": a.started_at,
                "ended_at": a.ended_at,
                "input_digest": a.input_digest,
                "output_digest": a.output_digest,
                "error_code": a.error_code,
                "source_tables": a.source_tables,
                "target_tables": a.target_tables,
                "column_lineage": a.column_lineage,
            }
            for a in res.attempts
        ]
        self.store.record_lineage_attempts(lineage_records)

        return {
            "run_id": res.run_id,
            "mode": self.mode,
            "status": res.status,
            "batch_id": res.batch_id,
            "snapshot_id": res.context.get("snapshot_id"),
            "failed_node": res.failed_node,
            "error": res.error,
            "elapsed_sec": round(elapsed, 3),
            "executed_nodes": res.executed_nodes,
            "skipped_nodes": res.skipped_nodes,
            "layer_summaries": res.context.get("layer_summaries"),
            "dq": res.context["dq_report"].to_dict() if "dq_report" in res.context else None,
            "publish_result": res.context.get("publish_result"),
            "rollback_result": res.context.get("rollback_result"),
            "quarantine_evidence_dir": (
                self.settings.resolve_relative(res.context["quarantine_evidence_dir"])
                if res.context.get("quarantine_evidence_dir")
                else None
            ),
        }

    def _capture_four_fingerprints(self) -> dict[str, Any]:
        """Capture the 4 Spec Section 3 fingerprints:
        1) Gold ordered row digest
        2) Online full table ordered digest
        3) Online primary key set digest
        4) Current head snapshot_id
        """
        online_fp = self.store.compute_online_fingerprints()
        snap_id = online_fp["head_snapshot_id"]
        gold_digest: str | None = None
        if snap_id:
            gold_dir = self._mode_warehouse() / snap_id / "gold"
            gold_files = sorted(gold_dir.glob("*.parquet"))
            if gold_files:
                con = duckdb.connect()
                try:
                    gold_digest = compute_gold_ordered_digest(con, gold_files[0])
                finally:
                    con.close()
        return {
            "head_snapshot_id": snap_id,
            "gold_ordered_digest": gold_digest,
            "online_ordered_digest": online_fp["online_ordered_digest"],
            "online_key_set_digest": online_fp["online_key_set_digest"],
            "generation": online_fp["generation"],
            "online_row_count": online_fp["online_row_count"],
        }

    def _create_corrupted_march_copy(self, source_dir: Path, work_fault_dir: Path) -> Path:
        """Copy the March (2024-03) partition into work_fault_dir (never mutating source!),
        keeping exact row count and schema, then mutate:
        - First 10% rows: PULocationID = NULL
        - Next 10% rows: fare_amount = -abs(fare_amount) - 10.0
        - Next 1% rows: tpep_pickup_datetime shifted out of 2024 Q1 (+120 days)
        """
        if work_fault_dir.exists():
            shutil.rmtree(work_fault_dir)
        work_fault_dir.mkdir(parents=True, exist_ok=True)

        src_files = sorted(source_dir.rglob("*.parquet"))
        march_files: list[Path] = []
        for sf in src_files:
            rel = sf.relative_to(source_dir)
            if "2024-03" in rel.as_posix() or "2024_03" in rel.as_posix():
                dst = work_fault_dir / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(sf, dst)
                march_files.append(dst)

        if not march_files:
            raise RuntimeError("No 2024-03 partition found for fault injection")

        # Read physical Parquet file directly (without Hive partition column injection)
        target_march = max(march_files, key=lambda p: p.stat().st_size)
        table = pq.ParquetFile(target_march).read()
        n = table.num_rows
        c10 = int(n * 0.10)
        c20 = c10 + int(n * 0.10)
        c21 = c20 + max(1, int(n * 0.01))

        # 1) First 10%: null PULocationID (preserve exact physical integer Arrow type via C++ pc.if_else)
        pu_idx = table.schema.get_field_index("PULocationID")
        pu_field = table.schema.field(pu_idx)
        pu_mask = np.zeros(n, dtype=bool)
        pu_mask[:c10] = True
        new_pu = pc.if_else(pa.array(pu_mask), pa.scalar(None, type=pu_field.type), table.column(pu_idx))
        table = table.set_column(pu_idx, pu_field, new_pu)

        # 2) Next 10%: negative fare_amount
        fare_idx = table.schema.get_field_index("fare_amount")
        fare_field = table.schema.field(fare_idx)
        fare_np = table.column(fare_idx).to_numpy(zero_copy_only=False).astype(np.float64).copy()
        fare_np[c10:c20] = -np.abs(fare_np[c10:c20]) - 10.0
        table = table.set_column(fare_idx, fare_field, pa.array(fare_np, type=fare_field.type))

        # 3) Next 1%: pickup datetime shifted out of quarter (+120 days)
        pu_ts_idx = table.schema.get_field_index("tpep_pickup_datetime")
        pu_ts_field = table.schema.field(pu_ts_idx)
        pu_ts_int = table.column(pu_ts_idx).cast(pa.int64()).to_numpy(zero_copy_only=False).copy()
        shift_us = 120 * 86_400 * 1_000_000
        pu_ts_int[c20:c21] += shift_us
        new_pu_ts = pa.array(pu_ts_int, type=pa.int64()).cast(pu_ts_field.type)
        table = table.set_column(pu_ts_idx, pu_ts_field, new_pu_ts)

        pq.write_table(table, target_march, compression="snappy")
        return work_fault_dir

    def run_fault_injection_drill(self, clean_source_dir: Path | None = None) -> dict[str, Any]:
        """Run both Spec Section 3 recovery drills:
        1) Corrupted March batch (10% null zone + 10% neg fare + 1% oob time) -> DQ gate blocks + rollback_to_snapshot
        2) Pre-commit exception after UPSERT and before COMMIT -> transaction rolls back cleanly
        Verify all 4 fingerprints before vs after are 100% identical (zero contamination!).
        """
        before = self._capture_four_fingerprints()
        if before["head_snapshot_id"] is None:
            raise RuntimeError("Fault injection drill requires an already-published healthy baseline snapshot")

        src = clean_source_dir
        if src is None:
            src = (self.settings.work_dir / "demo_source") if self.mode == "demo" else self.settings.source_dir

        # Drill 1: Corrupted March partition -> DQ01/DQ02/DQ08 gate interception + rollback
        fault_dir = self.settings.work_dir / "fault_injection" / f"{self.mode}_corrupted_march"
        corrupted_src = self._create_corrupted_march_copy(src, fault_dir)
        dq_drill_res = self.run_batch(
            source_dir=corrupted_src,
            logical_batch="2024_q1_fault_march",
            enforce_full_baseline=False,
        )
        after_dq = self._capture_four_fingerprints()

        # Drill 2: Pre-commit exception after UPSERT and before COMMIT
        precommit_res = self.run_batch(
            source_dir=src,
            logical_batch="2024_q1_precommit_fault",
            enforce_full_baseline=False,
            inject_pre_commit_error=True,
        )
        after_precommit = self._capture_four_fingerprints()

        # Failed candidate snapshots must have 0 hits in online table
        failed_snap_1 = dq_drill_res.get("snapshot_id")
        failed_snap_2 = precommit_res.get("snapshot_id")
        hits_failed_1 = self.store.count_rows_for_snapshot(failed_snap_1) if failed_snap_1 and failed_snap_1 != before["head_snapshot_id"] else 0
        hits_failed_2 = self.store.count_rows_for_snapshot(failed_snap_2) if failed_snap_2 and failed_snap_2 != before["head_snapshot_id"] else 0

        four_keys = ("head_snapshot_id", "gold_ordered_digest", "online_ordered_digest", "online_key_set_digest")
        dq_zero_contamination = all(before[k] == after_dq[k] for k in four_keys)
        precommit_zero_contamination = all(before[k] == after_precommit[k] for k in four_keys)
        zero_contamination = (
            dq_zero_contamination
            and precommit_zero_contamination
            and dq_drill_res["status"] == "quarantined_rollback"
            and precommit_res["status"] == "failed"
            and hits_failed_1 == 0
            and hits_failed_2 == 0
        )

        # Clean up temporary corrupted parquet copy
        shutil.rmtree(fault_dir, ignore_errors=True)

        # Update portal_snapshot.json with verified fault-injection status
        portal_path = self.settings.artifacts_dir / "portal_snapshot.json"
        if portal_path.exists():
            pdata = load_json(portal_path)
            pdata["dq"]["rollback_status"] = "verified_zero_contamination" if zero_contamination else "contamination_detected"
            pdata["dq"]["fault_injection_verified"] = True
            pdata["dq"]["zero_contamination"] = zero_contamination
            export_portal_snapshot(portal_path, pdata)

        return {
            "before": before,
            "after_dq_drill": after_dq,
            "after_precommit_drill": after_precommit,
            "dq_drill_status": dq_drill_res["status"],
            "dq_drill_failed_rules": (dq_drill_res.get("dq") or {}).get("failed_rules", []),
            "dq_drill_rollback": dq_drill_res.get("rollback_result"),
            "dq_drill_quarantine_evidence": dq_drill_res.get("quarantine_evidence_dir"),
            "precommit_drill_status": precommit_res["status"],
            "precommit_drill_error": precommit_res.get("error"),
            "precommit_drill_rollback": precommit_res.get("rollback_result"),
            "failed_batch_online_hits": {"dq_drill": hits_failed_1, "precommit_drill": hits_failed_2},
            "zero_contamination": zero_contamination,
        }

    def restore_historical_snapshot(self, target_snapshot_id: str, reason: str = "manual_restore") -> dict[str, Any]:
        """Explicitly restore an older immutable snapshot by rebuilding online table from offline manifest & parity check."""
        snap_dir = self._mode_warehouse() / target_snapshot_id
        manifest_path = snap_dir / "manifest.json"
        if not manifest_path.exists():
            raise FileNotFoundError(f"Snapshot manifest not found: {target_snapshot_id}")
        root_manifest = load_json(manifest_path)
        offline_manifest = load_json(snap_dir / "offline" / "manifest.json")
        base_dir = self.settings.warehouse_dir.parent
        ok, errs = verify_manifest_files(offline_manifest, base_dir)
        if not ok:
            raise RuntimeError(f"Offline manifest verification failed for restore: {errs}")
        offline_pq = (base_dir / offline_manifest["files"][0]["relative_path"]).resolve()
        expected_grid = int(root_manifest["expected_grid_size"])
        head = self.store.get_release_head()
        gen = int(head["generation"]) if head else None

        rb = self.store.rollback_to_snapshot(
            target_snapshot_id=target_snapshot_id,
            expected_generation=gen,
            reason=reason,
            run_id=f"restore_{uuid.uuid4().hex[:10]}",
            batch_id=root_manifest["batch_id"],
            rule_version=root_manifest["rule_version"],
            restore_parquet=offline_pq,
            expected_grid_size=expected_grid,
        )
        if rb.get("action") == "restored":
            latest_rel = (
                Path(self.settings.warehouse_dir.name)
                / self.mode
                / target_snapshot_id
                / "manifest.json"
            ).as_posix()
            atomic_write_json(
                self._latest_json_path(),
                {
                    "mode": self.mode,
                    "snapshot_id": target_snapshot_id,
                    "parent_snapshot_id": root_manifest.get("parent_snapshot_id"),
                    "generation": rb["generation"],
                    "batch_id": root_manifest["batch_id"],
                    "manifest_path": latest_rel,
                },
            )
        return rb
