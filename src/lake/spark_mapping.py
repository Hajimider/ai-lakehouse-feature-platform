"""Spark/Iceberg input projection and layer verification helper (Spec Section 6)."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import duckdb

from lake.storage.versioning import load_json


def _sql_quote(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"


def export_spark_inputs(
    warehouse_dir: Path,
    work_dir: Path,
    mode: str,
    snapshot_id: str,
) -> dict[str, Any]:
    """Project verified manifest layers into relative `work/spark_input/{layer}/` with snapshot_id attached."""
    snap_dir = warehouse_dir / mode / snapshot_id
    root_manifest = load_json(snap_dir / "manifest.json")

    spark_root = work_dir / "spark_input"
    if spark_root.exists():
        shutil.rmtree(spark_root)
    spark_root.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()
    try:
        con.execute("SET TimeZone='UTC'")
        layer_stats: dict[str, dict[str, Any]] = {}
        for layer in ("bronze", "silver", "quarantine", "gold"):
            layer_dir = spark_root / layer
            layer_dir.mkdir(parents=True, exist_ok=True)
            l_manifest_rel = root_manifest["layers"][layer]
            l_manifest = load_json((snap_dir.parent.parent.parent / l_manifest_rel).resolve())
            src_files = [
                (snap_dir.parent.parent.parent / f["relative_path"]).resolve()
                for f in l_manifest["files"]
            ]
            if not src_files:
                raise FileNotFoundError(f"No parquet files found for layer {layer} in {snapshot_id}")

            out_parquet = layer_dir / f"{layer}.parquet"
            src_list = "[" + ", ".join(_sql_quote(p) for p in src_files) + "]"
            cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({src_list})").fetchall()]
            if "snapshot_id" in cols:
                con.execute(
                    f"COPY (SELECT * FROM read_parquet({src_list})) TO {_sql_quote(out_parquet)} (FORMAT PARQUET, COMPRESSION SNAPPY)"
                )
            else:
                con.execute(
                    f"COPY (SELECT *, '{snapshot_id}' AS snapshot_id FROM read_parquet({src_list})) TO {_sql_quote(out_parquet)} (FORMAT PARQUET, COMPRESSION SNAPPY)"
                )
            cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet({_sql_quote(out_parquet)})").fetchone()[0]
            layer_stats[layer] = {"rows": int(cnt), "relative_path": f"work/spark_input/{layer}/{layer}.parquet"}

        # Cross-layer verification matching sql/002_iceberg_spark_mapping.sql
        ver = con.execute(
            f"""
            SELECT
                (SELECT COUNT(*) FROM read_parquet({_sql_quote(spark_root / 'bronze' / 'bronze.parquet')})) AS bronze_rows,
                (SELECT COUNT(*) FROM read_parquet({_sql_quote(spark_root / 'silver' / 'silver.parquet')})) AS silver_rows,
                (SELECT COUNT(*) FROM read_parquet({_sql_quote(spark_root / 'quarantine' / 'quarantine.parquet')})) AS quarantine_rows,
                (SELECT COALESCE(SUM(demand), 0) FROM read_parquet({_sql_quote(spark_root / 'gold' / 'gold.parquet')})) AS gold_demand_sum,
                (SELECT COALESCE(ROUND(SUM(fare_amount), 2), 0.0) FROM read_parquet({_sql_quote(spark_root / 'silver' / 'silver.parquet')})) AS silver_fare_sum,
                (SELECT COALESCE(ROUND(SUM(fare_sum), 2), 0.0) FROM read_parquet({_sql_quote(spark_root / 'gold' / 'gold.parquet')})) AS gold_fare_sum
            """
        ).fetchone()
        assert ver is not None
        bronze_rows, silver_rows, quar_rows, gold_demand, silver_fare, gold_fare = (
            int(ver[0]),
            int(ver[1]),
            int(ver[2]),
            int(ver[3]),
            float(ver[4]),
            float(ver[5]),
        )
        aligned = (
            bronze_rows == silver_rows + quar_rows
            and silver_rows == gold_demand
            and abs(silver_fare - gold_fare) <= 1e-6
        )
        return {
            "snapshot_id": snapshot_id,
            "mode": mode,
            "layers": layer_stats,
            "verification": {
                "bronze_rows": bronze_rows,
                "silver_rows": silver_rows,
                "quarantine_rows": quar_rows,
                "gold_demand_sum": gold_demand,
                "silver_fare_sum": silver_fare,
                "gold_fare_sum": gold_fare,
                "aligned": aligned,
            },
        }
    finally:
        con.close()
