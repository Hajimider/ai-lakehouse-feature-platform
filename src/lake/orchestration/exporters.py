"""Airflow DAG and Prefect Flow exporters reusing the exact same node functions, topology, retries & rollback."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from lake.orchestration.dag import DAGNode, ReentrantDAGRunner


@dataclass
class ExportedTaskSpec:
    task_id: str
    callable_fn: Callable[[dict[str, Any]], dict[str, Any]]
    upstream: tuple[str, ...]
    retries: int
    trigger_rule: str = "all_success"


@dataclass
class ExportedWorkflowSpec:
    framework: str  # "airflow" | "prefect"
    workflow_id: str
    tasks: dict[str, ExportedTaskSpec]
    edges: list[tuple[str, str]]
    failure_branch: dict[str, Any]
    native_object: Any = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def task_ids(self) -> list[str]:
        return list(self.tasks.keys())


def export_airflow_dag(
    runner: ReentrantDAGRunner,
    dag_id: str = "ai_lakehouse_feature_platform",
) -> ExportedWorkflowSpec:
    """Export canonical Airflow DAG specification (and native Airflow DAG if apache-airflow is installed)."""
    topo = runner.topological_order()
    tasks: dict[str, ExportedTaskSpec] = {}
    for name in topo:
        node: DAGNode = runner.nodes[name]
        tasks[name] = ExportedTaskSpec(
            task_id=name,
            callable_fn=node.fn,
            upstream=node.depends_on,
            retries=node.max_retries,
            trigger_rule="all_success",
        )

    edges = list(runner.edges())
    failure_branch = {
        "trigger_from": ["quality", "parity", "publish"],
        "target_task": "quarantine_rollback",
        "trigger_rule": "one_failed",
        "handler": runner.rollback_handler,
    }

    native_dag = None
    try:
        from datetime import datetime

        from airflow import DAG  # type: ignore[import-not-found]
        from airflow.operators.python import PythonOperator  # type: ignore[import-not-found]

        with DAG(dag_id=dag_id, start_date=datetime(2024, 1, 1), schedule=None, catchup=False) as dag:
            ops: dict[str, Any] = {}
            for tid, spec in tasks.items():
                ops[tid] = PythonOperator(
                    task_id=tid,
                    python_callable=spec.callable_fn,
                    retries=spec.retries,
                )
            for u, v in edges:
                ops[u] >> ops[v]
            if runner.rollback_handler is not None:
                rb_op = PythonOperator(
                    task_id="quarantine_rollback",
                    python_callable=runner.rollback_handler,
                    trigger_rule="one_failed",
                )
                for src in failure_branch["trigger_from"]:
                    if src in ops:
                        ops[src] >> rb_op
            native_dag = dag
    except ImportError:
        native_dag = None

    return ExportedWorkflowSpec(
        framework="airflow",
        workflow_id=dag_id,
        tasks=tasks,
        edges=edges,
        failure_branch=failure_branch,
        native_object=native_dag,
        metadata={"topological_order": topo},
    )


def export_prefect_flow(
    runner: ReentrantDAGRunner,
    flow_name: str = "ai_lakehouse_feature_platform",
) -> ExportedWorkflowSpec:
    """Export canonical Prefect Flow specification (and native Prefect flow if prefect is installed)."""
    topo = runner.topological_order()
    tasks: dict[str, ExportedTaskSpec] = {}
    for name in topo:
        node: DAGNode = runner.nodes[name]
        tasks[name] = ExportedTaskSpec(
            task_id=name,
            callable_fn=node.fn,
            upstream=node.depends_on,
            retries=node.max_retries,
            trigger_rule="all_success",
        )

    edges = list(runner.edges())
    failure_branch = {
        "trigger_from": ["quality", "parity", "publish"],
        "target_task": "quarantine_rollback",
        "trigger_rule": "on_failure",
        "handler": runner.rollback_handler,
    }

    native_flow = None
    try:
        from prefect import flow, task  # type: ignore[import-not-found]

        @flow(name=flow_name)
        def _prefect_flow(initial_context: dict[str, Any]) -> dict[str, Any]:
            ctx = dict(initial_context)
            try:
                for tid in topo:
                    spec = tasks[tid]
                    wrapped = task(name=tid, retries=spec.retries)(spec.callable_fn)
                    out = wrapped(ctx) or {}
                    ctx.update(out.get("context_updates", {}))
                return ctx
            except Exception as exc:  # noqa: BLE001
                if runner.rollback_handler is not None:
                    ctx["rollback_result"] = runner.rollback_handler(ctx, exc)
                raise

        native_flow = _prefect_flow
    except ImportError:
        native_flow = None

    return ExportedWorkflowSpec(
        framework="prefect",
        workflow_id=flow_name,
        tasks=tasks,
        edges=edges,
        failure_branch=failure_branch,
        native_object=native_flow,
        metadata={"topological_order": topo},
    )
