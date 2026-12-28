"""Same-host HTTP keep-alive point-lookup latency & throughput benchmark (Spec Section 8)."""

from __future__ import annotations

import concurrent.futures
import json
import math
import os
import platform
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import IO, Any

import httpx
import uvicorn

from lake.api.app import create_app
from lake.api.portal import export_portal_snapshot, validate_portal_snapshot
from lake.config import Settings
from lake.contracts import BENCHMARK_P95_BUDGET_MS, DEMO_SEED
from lake.features.store import FeatureStore, create_feature_store
from lake.storage.versioning import atomic_write_json, load_json
from lake.time_utils import format_utc_iso

_SUBPROCESS_SERVER_SNIPPET = (
    "import sys, uvicorn; "
    "from lake.api.app import create_app; "
    "from lake.config import load_settings; "
    "cfg = load_settings(); "
    "app = create_app(settings=cfg, mode=cfg.default_mode); "
    "uvicorn.run(app, host='127.0.0.1', port=int(sys.argv[1]), log_level='error', access_log=False)"
)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _nearest_rank_percentile(sorted_vals: list[float], pct: float) -> float:
    """Exact nearest-rank percentile (for n=10000 and pct=95, returns 9500th value = index 9499)."""
    if not sorted_vals:
        return 0.0
    n = len(sorted_vals)
    rank = max(1, min(n, math.ceil((pct / 100.0) * n)))
    return float(sorted_vals[rank - 1])


def _build_subprocess_env(settings: Settings, mode: str, workers: int) -> dict[str, str]:
    env = dict(os.environ)
    max_conn = max(settings.api_pool_max, workers)
    min_conn = min(max(settings.api_pool_min, workers), max_conn)
    env["LAKE_PROJECT_ROOT"] = str(settings.project_root)
    env["LAKE_SOURCE_DIR"] = str(settings.source_dir)
    env["LAKE_WAREHOUSE_DIR"] = str(settings.warehouse_dir)
    env["LAKE_WORK_DIR"] = str(settings.work_dir)
    env["LAKE_ARTIFACTS_DIR"] = str(settings.artifacts_dir)
    env["LAKE_PG_SCHEMA"] = settings.pg_schema
    env["LAKE_MODE"] = mode
    env["LAKE_API_POOL_MIN"] = str(min_conn)
    env["LAKE_API_POOL_MAX"] = str(max_conn)
    if settings.database_url:
        env["LAKE_DATABASE_URL"] = settings.database_url
    else:
        env.pop("LAKE_DATABASE_URL", None)
    if settings.readonly_database_url:
        env["LAKE_READONLY_DATABASE_URL"] = settings.readonly_database_url
    else:
        env.pop("LAKE_READONLY_DATABASE_URL", None)
    return env


def run_http_benchmark(
    settings: Settings,
    mode: str,
    store: FeatureStore | None = None,
    workers: int = 10,
    requests_per_worker: int = 1000,
    warmup: int = 100,
    key_count: int = 1000,
    p95_budget_ms: float = BENCHMARK_P95_BUDGET_MS,
) -> dict[str, Any]:
    """Run same-host HTTP/1.1 keep-alive point lookup benchmark against a live local Uvicorn server."""
    active_store = store or create_feature_store(settings, mode)
    owns_store = store is None

    try:
        head = active_store.get_release_head()
        if head is None:
            raise RuntimeError(f"No published snapshot for mode={mode}; run pipeline before benchmark")
        snapshot_id = head["current_snapshot"]
        backend_name = active_store.health_check().get("backend")

        keys = active_store.sample_valid_keys(limit=key_count, seed=DEMO_SEED)
        if not keys:
            raise RuntimeError("No valid feature keys available for benchmark")
    finally:
        # In subprocess mode (store is None), release parent connections before launching the server process
        if owns_store:
            active_store.close()

    payloads = [
        {
            "request_id": f"bench_{i}",
            "pu_location_id": z,
            "event_ts": format_utc_iso(hr + timedelta(minutes=15)),
        }
        for i, (z, hr) in enumerate(keys)
    ]
    payload_bytes = [json.dumps(p).encode("utf-8") for p in payloads]
    json_headers = {"Content-Type": "application/json"}

    port = _find_free_port()
    base_url = f"http://127.0.0.1:{port}"
    server: uvicorn.Server | None = None
    thread: threading.Thread | None = None
    proc: subprocess.Popen[bytes] | None = None
    stderr_file: IO[bytes] | None = None

    def _read_stderr_tail(limit: int = 1000) -> str:
        if stderr_file is None:
            return ""
        try:
            stderr_file.flush()
            stderr_file.seek(0)
            return stderr_file.read().decode("utf-8", errors="replace")[-limit:]
        except Exception:  # noqa: BLE001
            return ""

    try:
        if owns_store:
            # Spawn a dedicated Uvicorn subprocess so 10 concurrent benchmark threads do not contend on Python GIL.
            # Route stderr to an unbuffered temp file instead of subprocess.PIPE to prevent OS pipe-buffer deadlocks.
            sub_env = _build_subprocess_env(settings, mode, workers)
            stderr_file = tempfile.TemporaryFile(mode="w+b")
            proc = subprocess.Popen(
                [sys.executable, "-c", _SUBPROCESS_SERVER_SNIPPET, str(port)],
                env=sub_env,
                stdout=subprocess.DEVNULL,
                stderr=stderr_file,
            )
        else:
            app = create_app(settings=settings, store=active_store, mode=mode)
            config = uvicorn.Config(
                app,
                host="127.0.0.1",
                port=port,
                log_level="error",
                access_log=False,
            )
            server = uvicorn.Server(config)
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()

        deadline = time.perf_counter() + 20.0
        ready = False
        while time.perf_counter() < deadline:
            if proc is not None and proc.poll() is not None:
                err_tail = _read_stderr_tail(500)
                raise RuntimeError(f"Benchmark server subprocess exited early (code={proc.returncode}): {err_tail}")
            try:
                r = httpx.get(f"{base_url}/healthz", timeout=1.0, trust_env=False)
                if r.status_code == 200:
                    ready = True
                    break
            except Exception:  # noqa: BLE001
                time.sleep(0.05)
        if not ready:
            err_tail = _read_stderr_tail(500)
            detail = f": {err_tail}" if err_tail else ""
            raise RuntimeError(f"Local benchmark HTTP server failed to become ready{detail}")

        # 1. Cold-start latency (first un-warmed request recorded separately)
        with httpx.Client(base_url=base_url, timeout=30.0, trust_env=False) as cold_client:
            t0 = time.perf_counter()
            resp = cold_client.post("/v1/features/online", content=payload_bytes[0], headers=json_headers)
            _ = resp.content
            cold_start_ms = (time.perf_counter() - t0) * 1000.0
            if resp.status_code != 200:
                raise RuntimeError(f"Cold-start request failed with status {resp.status_code}")

        # 2. Warmup requests over keep-alive connection
        with httpx.Client(base_url=base_url, timeout=10.0, trust_env=False) as warm_client:
            n_keys = len(payload_bytes)
            for i in range(warmup):
                r = warm_client.post(
                    "/v1/features/online",
                    content=payload_bytes[i % n_keys],
                    headers=json_headers,
                )
                if r.status_code != 200:
                    raise RuntimeError(f"Warmup request failed: {r.status_code}")

        # 3. Measured concurrent keep-alive phase
        def _worker(worker_id: int) -> tuple[list[float], int]:
            lats: list[float] = []
            errs = 0
            limits = httpx.Limits(max_keepalive_connections=4, max_connections=4)
            with httpx.Client(base_url=base_url, timeout=10.0, limits=limits, trust_env=False) as client:
                n_keys = len(payload_bytes)
                for i in range(requests_per_worker):
                    body = payload_bytes[(worker_id * 97 + i) % n_keys]
                    ts0 = time.perf_counter()
                    try:
                        res = client.post("/v1/features/online", content=body, headers=json_headers)
                        _ = res.content  # ensure full response body is read
                        dt_ms = (time.perf_counter() - ts0) * 1000.0
                        if res.status_code == 200:
                            lats.append(dt_ms)
                        else:
                            errs += 1
                    except Exception:  # noqa: BLE001
                        errs += 1
            return lats, errs

        all_latencies: list[float] = []
        total_errors = 0
        wall_start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_worker, w) for w in range(workers)]
            for fut in concurrent.futures.as_completed(futs):
                lats, errs = fut.result()
                all_latencies.extend(lats)
                total_errors += errs
        wall_sec = time.perf_counter() - wall_start

    finally:
        if server is not None:
            server.should_exit = True
        if thread is not None:
            thread.join(timeout=5.0)
        if proc is not None:
            try:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5.0)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        try:
                            proc.wait(timeout=3.0)
                        except subprocess.TimeoutExpired:
                            pass
            finally:
                if stderr_file is not None:
                    stderr_file.close()
        elif stderr_file is not None:
            stderr_file.close()

    total_requests = workers * requests_per_worker
    all_latencies.sort()
    p50 = _nearest_rank_percentile(all_latencies, 50.0)
    p95 = _nearest_rank_percentile(all_latencies, 95.0)
    p99 = _nearest_rank_percentile(all_latencies, 99.0)
    error_rate = total_errors / total_requests if total_requests > 0 else 1.0
    throughput = total_requests / wall_sec if wall_sec > 0 else 0.0
    passed = (p95 <= p95_budget_ms) and (total_errors == 0)

    report = {
        "mode": mode,
        "snapshot_id": snapshot_id,
        "sample_size": total_requests,
        "distinct_keys": len(payloads),
        "concurrency": workers,
        "warmup": warmup,
        "cold_start_ms": round(cold_start_ms, 3),
        "p50_ms": round(p50, 3),
        "p95_ms": round(p95, 3),
        "p99_ms": round(p99, 3),
        "throughput_rps": round(throughput, 2),
        "wall_sec": round(wall_sec, 3),
        "errors": total_errors,
        "error_rate": round(error_rate, 6),
        "p95_budget_ms": p95_budget_ms,
        "passed": passed,
        "hardware": {
            "platform": platform.system(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count(),
            "python_version": platform.python_version(),
        },
        "pool": {
            "backend": backend_name,
            "min_conn": settings.api_pool_min,
            "max_conn": settings.api_pool_max,
        },
    }

    # Persist detailed benchmark report (lightweight JSON, no secrets/paths)
    settings.artifacts_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(settings.artifacts_dir / f"benchmark_{mode}.json", report)

    # Merge benchmark metrics into artifacts/portal_snapshot.json if present
    portal_path: Path = settings.artifacts_dir / "portal_snapshot.json"
    if portal_path.exists():
        portal_data = load_json(portal_path)
        if portal_data.get("mode") == mode and portal_data.get("snapshot_id") == snapshot_id:
            portal_data["benchmark"] = {
                "sample_size": total_requests,
                "concurrency": workers,
                "warmup": warmup,
                "p50_ms": round(p50, 3),
                "p95_ms": round(p95, 3),
                "p99_ms": round(p99, 3),
                "cold_start_ms": round(cold_start_ms, 3),
                "throughput_rps": round(throughput, 2),
                "error_rate": round(error_rate, 6),
                "passed": passed,
            }
            validate_portal_snapshot(portal_data)
            export_portal_snapshot(portal_path, portal_data)

    return report
