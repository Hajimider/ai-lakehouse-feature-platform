"""Table-level and column-level DAG lineage graph with reverse provenance traversal."""

from __future__ import annotations

from collections import deque
from typing import Any

from lake.contracts import FEATURE_WINDOWS


def build_lineage_graph(
    snapshot_id: str | None,
    runs: list[dict[str, Any]],
) -> dict[str, Any]:
    """Construct complete acyclic table-level and column-level lineage graph for a snapshot."""
    run_ids = sorted({r["run_id"] for r in runs}) if runs else []
    node_run_map: dict[str, str | None] = {}
    for r in runs:
        node_run_map[r["node_name"]] = r["run_id"]

    table_nodes: list[dict[str, Any]] = [
        {"id": "source.nyc_tlc_parquet", "level": "table", "layer": "source", "run_id": node_run_map.get("discover")},
        {"id": "lake.bronze", "level": "table", "layer": "bronze", "run_id": node_run_map.get("bronze")},
        {"id": "lake.silver", "level": "table", "layer": "silver", "run_id": node_run_map.get("classify")},
        {"id": "lake.quarantine", "level": "table", "layer": "quarantine", "run_id": node_run_map.get("classify")},
        {"id": "lake.gold", "level": "table", "layer": "gold", "run_id": node_run_map.get("gold")},
        {"id": "lake.offline_pit_features", "level": "table", "layer": "offline", "run_id": node_run_map.get("offline")},
        {"id": "fs.zone_online_features", "level": "table", "layer": "online", "run_id": node_run_map.get("publish")},
    ]

    table_edges: list[dict[str, Any]] = [
        {"source": "source.nyc_tlc_parquet", "target": "lake.bronze", "node": "bronze", "expression": "read_parquet + sha256(source_row_id)"},
        {"source": "lake.bronze", "target": "lake.silver", "node": "classify", "expression": "len(reasons)=0 + NY->UTC + round_cents"},
        {"source": "lake.bronze", "target": "lake.quarantine", "node": "classify", "expression": "len(reasons)>0 + locatable_anomaly"},
        {"source": "lake.silver", "target": "lake.gold", "node": "gold", "expression": "GROUP BY (pu_location_id, hour_start) sums & counts"},
        {"source": "lake.quarantine", "target": "lake.gold", "node": "gold", "expression": "locatable_anomaly_count by (pu_location_id, hour_start)"},
        {"source": "lake.silver", "target": "lake.offline_pit_features", "node": "offline", "expression": "PIT [event_ts-W, event_ts) & available_ts < event_ts"},
        {"source": "lake.quarantine", "target": "lake.offline_pit_features", "node": "offline", "expression": "PIT locatable anomaly ratio"},
        {"source": "lake.gold", "target": "lake.offline_pit_features", "node": "offline", "expression": "grid alignment & conservation cross-check"},
        {"source": "lake.offline_pit_features", "target": "fs.zone_online_features", "node": "publish", "expression": "COPY staging + ON CONFLICT + 100% FULL OUTER JOIN parity"},
    ]

    # Column-level nodes and edges (guarantees full reverse trace from online mean_fare_24h -> gold -> silver -> bronze)
    column_nodes: list[dict[str, Any]] = [
        {"id": "lake.bronze.PULocationID", "level": "column", "table": "lake.bronze", "column": "PULocationID"},
        {"id": "lake.bronze.tpep_pickup_datetime", "level": "column", "table": "lake.bronze", "column": "tpep_pickup_datetime"},
        {"id": "lake.bronze.tpep_dropoff_datetime", "level": "column", "table": "lake.bronze", "column": "tpep_dropoff_datetime"},
        {"id": "lake.bronze.fare_amount", "level": "column", "table": "lake.bronze", "column": "fare_amount"},
        {"id": "lake.bronze.tip_amount", "level": "column", "table": "lake.bronze", "column": "tip_amount"},
        {"id": "lake.bronze.total_amount", "level": "column", "table": "lake.bronze", "column": "total_amount"},
        {"id": "lake.silver.pu_location_id", "level": "column", "table": "lake.silver", "column": "pu_location_id"},
        {"id": "lake.silver.pickup_ts", "level": "column", "table": "lake.silver", "column": "pickup_ts"},
        {"id": "lake.silver.available_ts", "level": "column", "table": "lake.silver", "column": "available_ts"},
        {"id": "lake.silver.fare_amount", "level": "column", "table": "lake.silver", "column": "fare_amount"},
        {"id": "lake.silver.tip_rate_12", "level": "column", "table": "lake.silver", "column": "tip_rate_12"},
        {"id": "lake.quarantine.locatable_anomaly", "level": "column", "table": "lake.quarantine", "column": "locatable_anomaly"},
        {"id": "lake.gold.demand", "level": "column", "table": "lake.gold", "column": "demand"},
        {"id": "lake.gold.fare_sum", "level": "column", "table": "lake.gold", "column": "fare_sum"},
        {"id": "lake.gold.tip_rate_sum", "level": "column", "table": "lake.gold", "column": "tip_rate_sum"},
        {"id": "lake.gold.locatable_anomaly_count", "level": "column", "table": "lake.gold", "column": "locatable_anomaly_count"},
    ]

    column_edges: list[dict[str, Any]] = [
        {"source": "lake.bronze.PULocationID", "target": "lake.silver.pu_location_id", "expression": "CAST(PULocationID AS INT) WHERE 1..265"},
        {"source": "lake.bronze.tpep_pickup_datetime", "target": "lake.silver.pickup_ts", "expression": "NY_wall_to_UTC_us(tpep_pickup_datetime)"},
        {"source": "lake.bronze.tpep_dropoff_datetime", "target": "lake.silver.available_ts", "expression": "GREATEST(NY_wall_to_UTC_us(dropoff), known_ingest_ts)"},
        {"source": "lake.bronze.fare_amount", "target": "lake.silver.fare_amount", "expression": "ROUND(fare_amount, 2) WHERE fare_amount >= 0"},
        {"source": "lake.bronze.tip_amount", "target": "lake.silver.tip_rate_12", "expression": "ROUND(tip_amount / fare_amount, 12)"},
        {"source": "lake.bronze.fare_amount", "target": "lake.silver.tip_rate_12", "expression": "denominator WHERE fare_amount > 0"},
        {"source": "lake.bronze.fare_amount", "target": "lake.quarantine.locatable_anomaly", "expression": "quarantine reason negative_fare/non_finite"},
        {"source": "lake.bronze.PULocationID", "target": "lake.quarantine.locatable_anomaly", "expression": "locatable iff zone in 1..265 & pickup_ts & available_ts"},
        {"source": "lake.silver.pu_location_id", "target": "lake.gold.demand", "expression": "COUNT(*) BY (pu_location_id, hour_start)"},
        {"source": "lake.silver.pickup_ts", "target": "lake.gold.demand", "expression": "date_trunc('hour', pickup_ts)"},
        {"source": "lake.silver.fare_amount", "target": "lake.gold.fare_sum", "expression": "SUM(fare_amount) BY (pu_location_id, hour_start)"},
        {"source": "lake.silver.tip_rate_12", "target": "lake.gold.tip_rate_sum", "expression": "SUM(tip_rate_12) BY (pu_location_id, hour_start)"},
        {"source": "lake.quarantine.locatable_anomaly", "target": "lake.gold.locatable_anomaly_count", "expression": "COUNT(*) FILTER (WHERE locatable_anomaly)"},
    ]

    for win, _ in FEATURE_WINDOWS:
        # Demand
        col_d = f"fs.zone_online_features.demand_{win}"
        column_nodes.append({"id": col_d, "level": "column", "table": "fs.zone_online_features", "column": f"demand_{win}"})
        column_edges.append({"source": "lake.gold.demand", "target": col_d, "expression": f"PIT rolling COUNT over {win} (available_ts < H)"})
        column_edges.append({"source": "lake.silver.available_ts", "target": col_d, "expression": "visibility filter available_ts < feature_hour"})

        # Mean fare
        col_f = f"fs.zone_online_features.mean_fare_{win}"
        column_nodes.append({"id": col_f, "level": "column", "table": "fs.zone_online_features", "column": f"mean_fare_{win}"})
        column_edges.append({"source": "lake.gold.fare_sum", "target": col_f, "expression": f"SUM(fare_cents)/100 / demand_{win} over {win}"})
        column_edges.append({"source": "lake.gold.demand", "target": col_f, "expression": f"denominator demand_{win} (NULL if 0)"})

        # Mean tip rate
        col_t = f"fs.zone_online_features.mean_tip_rate_{win}"
        column_nodes.append({"id": col_t, "level": "column", "table": "fs.zone_online_features", "column": f"mean_tip_rate_{win}"})
        column_edges.append({"source": "lake.gold.tip_rate_sum", "target": col_t, "expression": f"SUM(tip_rate_12) / valid_tip_cnt over {win}"})

        # Anomaly ratio
        col_a = f"fs.zone_online_features.anomaly_ratio_{win}"
        column_nodes.append({"id": col_a, "level": "column", "table": "fs.zone_online_features", "column": f"anomaly_ratio_{win}"})
        column_edges.append({"source": "lake.gold.locatable_anomaly_count", "target": col_a, "expression": f"anomaly / (demand + anomaly) over {win}"})
        column_edges.append({"source": "lake.gold.demand", "target": col_a, "expression": f"denominator demand + anomaly over {win}"})

        # Heat percentile
        col_h = f"fs.zone_online_features.heat_percentile_{win}"
        column_nodes.append({"id": col_h, "level": "column", "table": "fs.zone_online_features", "column": f"heat_percentile_{win}"})
        column_edges.append({"source": col_d, "target": col_h, "expression": f"(RANK() OVER (PARTITION BY feature_hour ORDER BY demand_{win} ASC) - 1) / 264"})

    return {
        "snapshot_id": snapshot_id,
        "run_ids": run_ids,
        "table_nodes": table_nodes,
        "table_edges": table_edges,
        "column_nodes": column_nodes,
        "column_edges": column_edges,
        "runs": runs,
    }


def trace_upstream_columns(graph: dict[str, Any], target_column_id: str) -> list[str]:
    """Traverse column_edges in reverse to collect all upstream ancestor column IDs."""
    rev_adj: dict[str, list[str]] = {}
    for edge in graph.get("column_edges", []):
        rev_adj.setdefault(edge["target"], []).append(edge["source"])

    visited: set[str] = set()
    order: list[str] = []
    q: deque[str] = deque([target_column_id])
    while q:
        cur = q.popleft()
        for up in rev_adj.get(cur, []):
            if up not in visited:
                visited.add(up)
                order.append(up)
                q.append(up)
    return order
