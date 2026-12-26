"""Tests for reentrant 10-node DAG, retries, Airflow/Prefect export parity, fault rollback & restore."""

from __future__ import annotations

from lake.config import Settings
from lake.contracts import DAG_EDGES, DAG_NODES
from lake.features.store import LocalFileFeatureStore
from lake.orchestration.dag import DAGNode, ReentrantDAGRunner, TransientIOError
from lake.orchestration.exporters import export_airflow_dag, export_prefect_flow
from lake.orchestration.pipeline import LakehousePipeline


def test_reentrant_dag_retries_and_checkpoint_skip() -> None:
    calls = {"a": 0, "b": 0}

    def fn_a(ctx):
        calls["a"] += 1
        return {"context_updates": {"batch_id": "b1"}, "digest_payload": {"v": 1}}

    def fn_b(ctx):
        calls["b"] += 1
        if calls["b"] < 3:
            raise TransientIOError("temporary_disk_busy")
        return {"context_updates": {"done": True}, "digest_payload": {"v": 2}}

    checkpoints: dict = {}
    nodes = {
        "discover": DAGNode("discover", fn_a, depends_on=(), max_retries=2),
        "bronze": DAGNode("bronze", fn_b, depends_on=("discover",), max_retries=2),
    }
    runner = ReentrantDAGRunner(nodes=nodes, checkpoint_store=checkpoints)
    r1 = runner.run(initial_context={"input_seed": "seed1"})
    assert r1.status == "succeeded"
    assert calls["b"] == 3  # 1 initial + 2 retries succeeded on attempt 3
    assert [a.status for a in r1.attempts if a.node_name == "bronze"] == ["retrying", "retrying", "succeeded"]

    # Second run with identical input skips both nodes via verified checkpoints
    r2 = runner.run(initial_context={"input_seed": "seed1"})
    assert r2.status == "succeeded"
    assert r2.skipped_nodes == ["discover", "bronze"]
    assert calls["a"] == 1 and calls["b"] == 3


def test_airflow_and_prefect_exporters_match_topology_and_failure_branch(tmp_settings: Settings) -> None:
    store = LocalFileFeatureStore(tmp_settings.warehouse_dir / "demo" / "_local_store")
    pipe = LakehousePipeline(settings=tmp_settings, mode="demo", store=store)
    runner = pipe.build_dag_runner(source_dir=tmp_settings.work_dir / "demo_source")

    af = export_airflow_dag(runner)
    pf = export_prefect_flow(runner)

    assert tuple(af.task_ids()) == DAG_NODES
    assert tuple(pf.task_ids()) == DAG_NODES
    assert tuple(af.edges) == DAG_EDGES
    assert tuple(pf.edges) == DAG_EDGES
    assert af.failure_branch["target_task"] == pf.failure_branch["target_task"] == "quarantine_rollback"
    assert af.failure_branch["trigger_from"] == pf.failure_branch["trigger_from"]
    assert af.failure_branch["handler"] is pf.failure_branch["handler"] is runner.rollback_handler

    for tid in DAG_NODES:
        assert af.tasks[tid].callable_fn is pf.tasks[tid].callable_fn is runner.nodes[tid].fn
        assert af.tasks[tid].retries == pf.tasks[tid].retries == 2


def test_demo_fault_injection_zero_contamination_and_historical_restore(tmp_settings: Settings) -> None:
    store = LocalFileFeatureStore(tmp_settings.warehouse_dir / "demo" / "_local_store")
    pipe = LakehousePipeline(settings=tmp_settings, mode="demo", store=store)

    # 1. Publish clean demo baseline
    res1 = pipe.run_batch()
    assert res1["status"] == "succeeded"
    snap1 = res1["snapshot_id"]
    assert res1["publish_result"]["parity"]["zero_drift"] is True

    # 1b. Idempotent re-run on BOTH same pipeline instance and fresh pipeline instance
    res1_same = pipe.run_batch()
    assert res1_same["status"] == "succeeded"
    assert res1_same["snapshot_id"] == snap1
    assert res1_same["publish_result"]["upserted_rows"] == 0
    assert res1_same["publish_result"]["generation"] == res1["publish_result"]["generation"]

    fresh_pipe = LakehousePipeline(settings=tmp_settings, mode="demo", store=store)
    res1_fresh = fresh_pipe.run_batch()
    assert res1_fresh["status"] == "succeeded"
    assert res1_fresh["snapshot_id"] == snap1
    assert res1_fresh["publish_result"]["upserted_rows"] == 0
    assert res1_fresh["publish_result"]["generation"] == res1["publish_result"]["generation"]

    # 2. Run fault injection drill (March corruption + pre-commit exception)
    drill = pipe.run_fault_injection_drill()
    assert drill["zero_contamination"] is True
    assert drill["dq_drill_status"] == "quarantined_rollback"
    assert set(drill["dq_drill_failed_rules"]).issuperset({"DQ01", "DQ02", "DQ08"})
    assert drill["precommit_drill_status"] == "failed"
    assert drill["failed_batch_online_hits"] == {"dq_drill": 0, "precommit_drill": 0}
    assert drill["before"]["head_snapshot_id"] == snap1
    assert drill["after_precommit_drill"]["head_snapshot_id"] == snap1

    # 3. Publish a second logical batch (new snapshot_id), then explicitly restore back to snap1
    res2 = pipe.run_batch(logical_batch="2024_q1_v2")
    assert res2["status"] == "succeeded"
    snap2 = res2["snapshot_id"]
    assert snap2 != snap1
    assert store.get_release_head()["current_snapshot"] == snap2

    # Concurrent rollback conflict check: stale expected_generation refuses overwrite
    conflict = store.rollback_to_snapshot(
        target_snapshot_id=snap1,
        expected_generation=1,
        reason="stale_worker_rollback",
        run_id="run_stale",
        batch_id="batch_stale",
        rule_version="v1.0.0",
    )
    assert conflict["conflict"] is True
    assert store.get_release_head()["current_snapshot"] == snap2

    # Explicit historical restore back to snap1
    restored = pipe.restore_historical_snapshot(snap1, reason="verify_restore")
    assert restored["action"] == "restored"
    assert store.get_release_head()["current_snapshot"] == snap1
    assert restored["parity"]["zero_drift"] is True
