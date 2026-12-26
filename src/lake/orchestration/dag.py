"""Lightweight reentrant 10-node DAG executor with transient I/O retries and failure branching."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from lake.contracts import DAG_EDGES, DAG_NODES, UTC
from lake.time_utils import format_utc_iso


class TransientIOError(OSError):
    """Transient I/O error eligible for bounded retries (max 2 retries = 3 total attempts)."""


class QualityGateFailedError(RuntimeError):
    """Raised when DQ gate fails and execution must branch directly to quarantine & rollback."""

    def __init__(self, message: str, dq_report: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.dq_report = dq_report or {}


@dataclass
class NodeAttempt:
    run_id: str
    node_name: str
    attempt: int
    node_key: str
    batch_id: str
    status: str  # "succeeded" | "skipped" | "failed" | "retrying" | "quarantined_rollback"
    started_at: str
    ended_at: str
    input_digest: str
    output_digest: str | None = None
    error_code: str | None = None
    snapshot_id: str | None = None
    source_tables: list[str] = field(default_factory=list)
    target_tables: list[str] = field(default_factory=list)
    column_lineage: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DAGNode:
    name: str
    fn: Callable[[dict[str, Any]], dict[str, Any]]
    depends_on: tuple[str, ...] = ()
    max_retries: int = 2
    source_tables: tuple[str, ...] = ()
    target_tables: tuple[str, ...] = ()
    verifier: Callable[[dict[str, Any], dict[str, Any]], bool] | None = None


@dataclass
class DAGExecutionResult:
    run_id: str
    batch_id: str
    status: str  # "succeeded" | "quarantined_rollback" | "failed"
    attempts: list[NodeAttempt]
    executed_nodes: list[str]
    skipped_nodes: list[str]
    failed_node: str | None = None
    error: str | None = None
    context: dict[str, Any] = field(default_factory=dict)


def compute_node_key(
    batch_id: str,
    parent_snapshot_id: str | None,
    node_name: str,
    input_digest: str,
) -> str:
    raw = json.dumps(
        {
            "batch_id": batch_id,
            "parent_snapshot_id": parent_snapshot_id,
            "node_name": node_name,
            "input_digest": input_digest,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _digest_obj(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class ReentrantDAGRunner:
    """Executes the canonical 10-node DAG in topological order with bounded retries and rollback branching."""

    def __init__(
        self,
        nodes: dict[str, DAGNode],
        rollback_handler: Callable[[dict[str, Any], Exception], dict[str, Any]] | None = None,
        checkpoint_store: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self.nodes = nodes
        self.rollback_handler = rollback_handler
        self.checkpoint_store = checkpoint_store if checkpoint_store is not None else {}

    def topological_order(self) -> list[str]:
        in_deg: dict[str, int] = {name: 0 for name in self.nodes}
        adj: dict[str, list[str]] = {name: [] for name in self.nodes}
        for name, node in self.nodes.items():
            for dep in node.depends_on:
                if dep not in self.nodes:
                    raise ValueError(f"Unknown dependency {dep!r} for node {name!r}")
                adj[dep].append(name)
                in_deg[name] += 1

        # Preserve canonical DAG_NODES order among ready nodes
        order_rank = {n: i for i, n in enumerate(DAG_NODES)}
        ready = sorted([n for n, d in in_deg.items() if d == 0], key=lambda x: order_rank.get(x, 999))
        result: list[str] = []
        while ready:
            cur = ready.pop(0)
            result.append(cur)
            for nxt in adj[cur]:
                in_deg[nxt] -= 1
                if in_deg[nxt] == 0:
                    ready.append(nxt)
                    ready.sort(key=lambda x: order_rank.get(x, 999))
        if len(result) != len(self.nodes):
            raise ValueError("Cycle detected in DAG definition")
        return result

    def edges(self) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        for name, node in self.nodes.items():
            for dep in node.depends_on:
                out.append((dep, name))
        return out

    def run(
        self,
        initial_context: dict[str, Any],
        run_id: str | None = None,
    ) -> DAGExecutionResult:
        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        ctx = dict(initial_context)
        ctx["run_id"] = rid
        attempts: list[NodeAttempt] = []
        executed: list[str] = []
        skipped: list[str] = []

        topo = self.topological_order()
        last_digest = _digest_obj(ctx.get("input_seed", rid))

        for node_name in topo:
            node = self.nodes[node_name]
            batch_id = str(ctx.get("batch_id", "pending"))
            parent_snap = ctx.get("parent_snapshot_id")
            node_key = compute_node_key(batch_id, parent_snap, node_name, last_digest)

            # Reentrancy: skip only if prior checkpoint succeeded AND verifier confirms artifact integrity
            cached = self.checkpoint_store.get(node_key)
            if cached is not None and cached.get("status") == "succeeded":
                verified = True
                if node.verifier is not None:
                    try:
                        verified = bool(node.verifier(ctx, cached["output"]))
                    except Exception:  # noqa: BLE001
                        verified = False
                if verified:
                    now_iso = format_utc_iso(datetime.now(UTC))
                    out = cached["output"]
                    ctx.update(out.get("context_updates", {}))
                    out_digest = str(cached.get("output_digest", _digest_obj(out)))
                    attempts.append(
                        NodeAttempt(
                            run_id=rid,
                            node_name=node_name,
                            attempt=1,
                            node_key=node_key,
                            batch_id=str(ctx.get("batch_id", batch_id)),
                            status="skipped",
                            started_at=now_iso,
                            ended_at=now_iso,
                            input_digest=last_digest,
                            output_digest=out_digest,
                            snapshot_id=ctx.get("snapshot_id"),
                            source_tables=list(node.source_tables),
                            target_tables=list(node.target_tables),
                        )
                    )
                    skipped.append(node_name)
                    last_digest = out_digest
                    continue

            # Execute with up to max_retries (2 retries = 3 total attempts) on transient I/O errors
            max_attempts = 1 + max(0, node.max_retries)
            succeeded = False
            last_exc: Exception | None = None

            for attempt_no in range(1, max_attempts + 1):
                started = format_utc_iso(datetime.now(UTC))
                try:
                    out = node.fn(ctx) or {}
                    ended = format_utc_iso(datetime.now(UTC))
                    ctx.update(out.get("context_updates", {}))
                    out_digest = _digest_obj(out.get("digest_payload", out))
                    attempts.append(
                        NodeAttempt(
                            run_id=rid,
                            node_name=node_name,
                            attempt=attempt_no,
                            node_key=node_key,
                            batch_id=str(ctx.get("batch_id", batch_id)),
                            status="succeeded",
                            started_at=started,
                            ended_at=ended,
                            input_digest=last_digest,
                            output_digest=out_digest,
                            snapshot_id=ctx.get("snapshot_id"),
                            source_tables=list(node.source_tables),
                            target_tables=list(node.target_tables),
                        )
                    )
                    self.checkpoint_store[node_key] = {
                        "status": "succeeded",
                        "output": out,
                        "output_digest": out_digest,
                    }
                    executed.append(node_name)
                    last_digest = out_digest
                    succeeded = True
                    break
                except (TransientIOError, TimeoutError, ConnectionError) as exc:
                    ended = format_utc_iso(datetime.now(UTC))
                    last_exc = exc
                    is_final = attempt_no >= max_attempts
                    attempts.append(
                        NodeAttempt(
                            run_id=rid,
                            node_name=node_name,
                            attempt=attempt_no,
                            node_key=node_key,
                            batch_id=str(ctx.get("batch_id", batch_id)),
                            status="failed" if is_final else "retrying",
                            started_at=started,
                            ended_at=ended,
                            input_digest=last_digest,
                            error_code=type(exc).__name__,
                            snapshot_id=ctx.get("snapshot_id"),
                            source_tables=list(node.source_tables),
                            target_tables=list(node.target_tables),
                        )
                    )
                    if is_final:
                        break
                except QualityGateFailedError as exc:
                    ended = format_utc_iso(datetime.now(UTC))
                    last_exc = exc
                    attempts.append(
                        NodeAttempt(
                            run_id=rid,
                            node_name=node_name,
                            attempt=attempt_no,
                            node_key=node_key,
                            batch_id=str(ctx.get("batch_id", batch_id)),
                            status="quarantined_rollback",
                            started_at=started,
                            ended_at=ended,
                            input_digest=last_digest,
                            error_code="QUALITY_GATE_FAILED",
                            snapshot_id=ctx.get("snapshot_id"),
                            source_tables=list(node.source_tables),
                            target_tables=list(node.target_tables),
                        )
                    )
                    break
                except Exception as exc:  # noqa: BLE001
                    ended = format_utc_iso(datetime.now(UTC))
                    last_exc = exc
                    attempts.append(
                        NodeAttempt(
                            run_id=rid,
                            node_name=node_name,
                            attempt=attempt_no,
                            node_key=node_key,
                            batch_id=str(ctx.get("batch_id", batch_id)),
                            status="failed",
                            started_at=started,
                            ended_at=ended,
                            input_digest=last_digest,
                            error_code=type(exc).__name__,
                            snapshot_id=ctx.get("snapshot_id"),
                            source_tables=list(node.source_tables),
                            target_tables=list(node.target_tables),
                        )
                    )
                    break

            if not succeeded:
                assert last_exc is not None
                rb_status = "quarantined_rollback" if isinstance(last_exc, QualityGateFailedError) else "failed"
                if self.rollback_handler is not None:
                    rb_started = format_utc_iso(datetime.now(UTC))
                    rb_out = self.rollback_handler(ctx, last_exc) or {}
                    ctx["rollback_result"] = rb_out
                    rb_ended = format_utc_iso(datetime.now(UTC))
                    attempts.append(
                        NodeAttempt(
                            run_id=rid,
                            node_name="quarantine_rollback",
                            attempt=1,
                            node_key=compute_node_key(str(ctx.get("batch_id", batch_id)), parent_snap, "quarantine_rollback", last_digest),
                            batch_id=str(ctx.get("batch_id", batch_id)),
                            status="succeeded",
                            started_at=rb_started,
                            ended_at=rb_ended,
                            input_digest=last_digest,
                            output_digest=_digest_obj(rb_out),
                            snapshot_id=ctx.get("last_good_snapshot_id"),
                            source_tables=["lake.quarantine"],
                            target_tables=["fs.release_head", "fs.dq_audit_log"],
                        )
                    )
                return DAGExecutionResult(
                    run_id=rid,
                    batch_id=str(ctx.get("batch_id", batch_id)),
                    status=rb_status,
                    attempts=attempts,
                    executed_nodes=executed,
                    skipped_nodes=skipped,
                    failed_node=node_name,
                    error=f"{type(last_exc).__name__}: {last_exc}",
                    context=ctx,
                )

        return DAGExecutionResult(
            run_id=rid,
            batch_id=str(ctx.get("batch_id", "unknown")),
            status="succeeded",
            attempts=attempts,
            executed_nodes=executed,
            skipped_nodes=skipped,
            context=ctx,
        )


def build_default_edges_map() -> dict[str, tuple[str, ...]]:
    deps: dict[str, list[str]] = {n: [] for n in DAG_NODES}
    for src, dst in DAG_EDGES:
        deps[dst].append(src)
    return {k: tuple(v) for k, v in deps.items()}
