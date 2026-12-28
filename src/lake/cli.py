"""CLI entrypoint (`lake-platform`) for migration, batch runs, fault drills, restore, benchmark & API serving."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import uvicorn

from lake.api.app import create_app
from lake.api.benchmark import run_http_benchmark
from lake.config import load_settings
from lake.contracts import BENCHMARK_P95_BUDGET_MS
from lake.features.store import create_feature_store
from lake.orchestration.pipeline import LakehousePipeline
from lake.spark_mapping import export_spark_inputs
from lake.storage.versioning import atomic_write_json


def _cmd_migrate(args: argparse.Namespace) -> int:
    settings = load_settings(database_url=args.database_url, pg_schema=args.schema)
    store = create_feature_store(settings, args.mode)
    try:
        sql_path = settings.sql_dir / "001_postgres_schema.sql"
        store.migrate(sql_path)
        print(json.dumps({"status": "migrated", "backend": store.health_check().get("backend"), "schema": settings.pg_schema}))
        return 0
    finally:
        store.close()


def _cmd_run_all(args: argparse.Namespace) -> int:
    mode = "full" if args.full else "demo"
    settings = load_settings(
        source_dir=Path(args.source_dir) if args.source_dir else None,
        database_url=args.database_url,
        pg_schema=args.schema,
    )
    store = create_feature_store(settings, mode)
    try:
        # Ensure schema exists before running
        store.migrate(settings.sql_dir / "001_postgres_schema.sql")
        pipe = LakehousePipeline(settings=settings, mode=mode, store=store)
        res = pipe.run_batch(enforce_full_baseline=not args.skip_baseline_check)
        output: dict[str, object] = {"pipeline": res}
        if res["status"] != "succeeded":
            print(json.dumps(output, indent=2, ensure_ascii=False))
            return 1

        if args.fault_injection:
            drill = pipe.run_fault_injection_drill()
            output["fault_injection"] = drill
            if not drill["zero_contamination"]:
                print(json.dumps(output, indent=2, ensure_ascii=False))
                return 2

        settings.artifacts_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(settings.artifacts_dir / f"run_report_{mode}.json", output)  # type: ignore[arg-type]
        print(json.dumps(output, indent=2, ensure_ascii=False))
        return 0
    finally:
        store.close()


def _cmd_restore(args: argparse.Namespace) -> int:
    settings = load_settings(database_url=args.database_url, pg_schema=args.schema)
    store = create_feature_store(settings, args.mode)
    try:
        pipe = LakehousePipeline(settings=settings, mode=args.mode, store=store)
        res = pipe.restore_historical_snapshot(args.snapshot, reason=args.reason)
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0
    finally:
        store.close()


def _cmd_benchmark(args: argparse.Namespace) -> int:
    settings = load_settings(database_url=args.database_url, pg_schema=args.schema)
    report = run_http_benchmark(
        settings=settings,
        mode=args.mode,
        workers=args.workers,
        requests_per_worker=args.requests_per_worker,
        warmup=args.warmup,
        key_count=args.keys,
        p95_budget_ms=args.p95_budget_ms,
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["passed"] else 1


def _cmd_spark_export(args: argparse.Namespace) -> int:
    settings = load_settings(database_url=args.database_url, pg_schema=args.schema)
    store = create_feature_store(settings, args.mode)
    try:
        snap = args.snapshot
        if not snap:
            head = store.get_release_head()
            if not head:
                raise RuntimeError(f"No published snapshot for mode={args.mode}")
            snap = head["current_snapshot"]
        res = export_spark_inputs(settings.warehouse_dir, settings.work_dir, args.mode, snap)
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0 if res["verification"]["aligned"] else 1
    finally:
        store.close()


def _cmd_serve(args: argparse.Namespace) -> int:
    settings = load_settings(database_url=args.database_url, pg_schema=args.schema)
    app = create_app(settings=settings, mode=args.mode)
    uvicorn.run(app, host=args.host, port=args.port)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="lake-platform", description="AI Lakehouse Feature Platform CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_mig = sub.add_parser("migrate", help="Apply PostgreSQL 18 schema migration")
    p_mig.add_argument("--mode", choices=["demo", "full"], default="demo")
    p_mig.add_argument("--database-url", default=None)
    p_mig.add_argument("--schema", default=None)
    p_mig.set_defaults(func=_cmd_migrate)

    p_run = sub.add_parser("run-all", help="Execute full 10-node lakehouse & feature pipeline")
    grp = p_run.add_mutually_exclusive_group()
    grp.add_argument("--demo", action="store_true", help="Run deterministic 60,000-row demo mode")
    grp.add_argument("--full", action="store_true", help="Run full 9,554,778-row NYC TLC Q1 2024 mode")
    p_run.add_argument("--fault-injection", action="store_true", help="Run DQ & pre-commit rollback drills")
    p_run.add_argument("--source-dir", default=None)
    p_run.add_argument("--skip-baseline-check", action="store_true")
    p_run.add_argument("--database-url", default=None)
    p_run.add_argument("--schema", default=None)
    p_run.set_defaults(func=_cmd_run_all)

    p_res = sub.add_parser("restore", help="Explicitly restore a historical immutable snapshot")
    p_res.add_argument("--mode", choices=["demo", "full"], default="demo")
    p_res.add_argument("--snapshot", required=True)
    p_res.add_argument("--reason", default="manual_restore")
    p_res.add_argument("--database-url", default=None)
    p_res.add_argument("--schema", default=None)
    p_res.set_defaults(func=_cmd_restore)

    p_bench = sub.add_parser("benchmark", help="Run same-host HTTP keep-alive point lookup benchmark")
    p_bench.add_argument("--mode", choices=["demo", "full"], default="demo")
    p_bench.add_argument("--workers", type=int, default=10)
    p_bench.add_argument("--requests-per-worker", type=int, default=1000)
    p_bench.add_argument("--warmup", type=int, default=100)
    p_bench.add_argument("--keys", type=int, default=1000)
    p_bench.add_argument("--p95-budget-ms", type=float, default=BENCHMARK_P95_BUDGET_MS)
    p_bench.add_argument("--database-url", default=None)
    p_bench.add_argument("--schema", default=None)
    p_bench.set_defaults(func=_cmd_benchmark)

    p_spark = sub.add_parser("spark-export", help="Project verified layers to work/spark_input/ for Iceberg mapping")
    p_spark.add_argument("--mode", choices=["demo", "full"], default="demo")
    p_spark.add_argument("--snapshot", default=None)
    p_spark.add_argument("--database-url", default=None)
    p_spark.add_argument("--schema", default=None)
    p_spark.set_defaults(func=_cmd_spark_export)

    p_srv = sub.add_parser("serve", help="Run FastAPI online feature and metadata server")
    p_srv.add_argument("--mode", choices=["demo", "full"], default="demo")
    p_srv.add_argument("--host", default="127.0.0.1")
    p_srv.add_argument("--port", type=int, default=8000)
    p_srv.add_argument("--database-url", default=None)
    p_srv.add_argument("--schema", default=None)
    p_srv.set_defaults(func=_cmd_serve)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
