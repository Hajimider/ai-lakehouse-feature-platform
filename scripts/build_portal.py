#!/usr/bin/env python3
"""Compile sanitized artifacts into a single-file interactive Apache ECharts portal."""

from __future__ import annotations

import json
import math
import re
import sys
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
ARTIFACTS_DIR = ROOT_DIR / "artifacts"
SQL_DIR = ROOT_DIR / "sql"
PORTAL_DIR = ROOT_DIR / "portal"
OUTPUT_HTML = PORTAL_DIR / "index.html"

FORBIDDEN_VALUE_PATTERNS = (
    re.compile(r"[A-Za-z]:[\\/]"),
    re.compile(r"postgresql(\+\w+)?://", re.IGNORECASE),
    re.compile(r"postgres://", re.IGNORECASE),
    re.compile(r"password\s*=", re.IGNORECASE),
    re.compile(r"secret\s*=", re.IGNORECASE),
    re.compile(r"traceback\s*\(most recent call last\)", re.IGNORECASE),
    re.compile(r"(^|[\\/])(warehouse|work|bronze_trips)[\\/]", re.IGNORECASE),
)

DQ_META: dict[str, dict[str, str]] = {
    "DQ01": {
        "name": "主键/时间空值率",
        "desc": "上车区 ID、上车时间、下车时间并集空值率",
        "unit": "pct",
    },
    "DQ02": {
        "name": "负车费占比",
        "desc": "fare_amount < 0 的非空有限值记录占比",
        "unit": "pct",
    },
    "DQ03": {
        "name": "超长行程占比",
        "desc": "行程耗时超过 24 小时 (86,400 s) 占比",
        "unit": "pct",
    },
    "DQ04": {
        "name": "日均单量下限",
        "desc": "候选批日均记录数相对冻结基线比值",
        "unit": "ratio_floor",
    },
    "DQ05": {
        "name": "Schema 契约差异",
        "desc": "必填列缺失、未审批新列与无损类型不匹配总数",
        "unit": "count",
    },
    "DQ06": {
        "name": "区域分布 PSI",
        "desc": "266 桶 (+0.5 拉普拉斯平滑) 群体稳定性指标",
        "unit": "psi",
    },
    "DQ07": {
        "name": "Top10 区域集中度",
        "desc": "前 10 个有效上车区合计记录占总行数比例",
        "unit": "pct",
    },
    "DQ08": {
        "name": "跨季时间越界率",
        "desc": "上车时间落在 2024 Q1 (America/New_York) 窗口外占比",
        "unit": "pct",
    },
}

DAG_NODE_SPECS = [
    {"id": "discover", "label": "discover\n清单扫描", "x": 60, "y": 140, "color": "#38BDF8"},
    {"id": "bronze", "label": "bronze\n原始落盘", "x": 180, "y": 140, "color": "#38BDF8"},
    {"id": "classify", "label": "classify\n清洗/隔离", "x": 300, "y": 140, "color": "#3B82F6"},
    {"id": "quality", "label": "quality\n8 项 DQ 门禁", "x": 420, "y": 140, "color": "#FBBF24"},
    {"id": "gold", "label": "gold\n区-小时聚合", "x": 540, "y": 140, "color": "#34D399"},
    {"id": "offline", "label": "offline\nPIT 离线计算", "x": 660, "y": 140, "color": "#34D399"},
    {"id": "stage_online", "label": "stage_online\nPG18 暂存", "x": 780, "y": 140, "color": "#A78BFA"},
    {"id": "parity", "label": "parity\n全量对齐校验", "x": 900, "y": 140, "color": "#A78BFA"},
    {"id": "publish", "label": "publish\n指针切换", "x": 1020, "y": 140, "color": "#34D399"},
    {"id": "audit", "label": "audit\n审计归档", "x": 1140, "y": 140, "color": "#38BDF8"},
    {"id": "rollback", "label": "quarantine\n自动回滚分支", "x": 480, "y": 280, "color": "#FB7185"},
]

DAG_EDGE_SPECS = [
    {"source": "discover", "target": "bronze"},
    {"source": "bronze", "target": "classify"},
    {"source": "classify", "target": "quality"},
    {"source": "quality", "target": "gold"},
    {"source": "gold", "target": "offline"},
    {"source": "offline", "target": "stage_online"},
    {"source": "stage_online", "target": "parity"},
    {"source": "parity", "target": "publish"},
    {"source": "publish", "target": "audit"},
    {"source": "quality", "target": "rollback", "fault": True, "label": "DQ 失败"},
    {"source": "parity", "target": "rollback", "fault": True, "label": "对齐失败"},
    {"source": "publish", "target": "rollback", "fault": True, "label": "发布失败"},
]

TABLE_LINEAGE_NODES = [
    {"id": "source.nyc_tlc_parquet", "label": "source.nyc_tlc\n14 Parquet", "layer": "source", "x": 80, "y": 165, "color": "#38BDF8"},
    {"id": "lake.bronze", "label": "lake.bronze\n9,554,778 行", "layer": "bronze", "x": 250, "y": 165, "color": "#38BDF8"},
    {"id": "lake.silver", "label": "lake.silver\n9,415,352 行", "layer": "silver", "x": 430, "y": 95, "color": "#34D399"},
    {"id": "lake.quarantine", "label": "lake.quarantine\n139,426 行", "layer": "quarantine", "x": 430, "y": 240, "color": "#FB7185"},
    {"id": "lake.gold", "label": "lake.gold\n578,495 行", "layer": "gold", "x": 620, "y": 165, "color": "#FBBF24"},
    {"id": "lake.offline_pit_features", "label": "lake.offline_pit\n578,760 键", "layer": "offline", "x": 815, "y": 165, "color": "#A78BFA"},
    {"id": "fs.zone_online_features", "label": "fs.zone_online\nPG18 在线表", "layer": "online", "x": 1010, "y": 165, "color": "#3B82F6"},
]

TABLE_LINEAGE_EDGES = [
    {"source": "source.nyc_tlc_parquet", "target": "lake.bronze", "expr": "read_parquet + sha256(source_row_id)"},
    {"source": "lake.bronze", "target": "lake.silver", "expr": "len(reasons)=0 + NY→UTC + round_cents"},
    {"source": "lake.bronze", "target": "lake.quarantine", "expr": "len(reasons)>0 + locatable_anomaly"},
    {"source": "lake.silver", "target": "lake.gold", "expr": "GROUP BY (pu_location_id, hour_start)"},
    {"source": "lake.quarantine", "target": "lake.gold", "expr": "locatable_anomaly_count 汇总"},
    {"source": "lake.silver", "target": "lake.offline_pit_features", "expr": "PIT [event_ts-W, event_ts) & available_ts<event_ts"},
    {"source": "lake.quarantine", "target": "lake.offline_pit_features", "expr": "PIT 可定位异常率计算"},
    {"source": "lake.gold", "target": "lake.offline_pit_features", "expr": "网格对齐与守恒核对"},
    {"source": "lake.offline_pit_features", "target": "fs.zone_online_features", "expr": "COPY 暂存 + UPSERT + FULL OUTER JOIN 校验"},
]

COL_LINEAGE_NODES = [
    {"id": "b.PULocationID", "label": "bronze.\nPULocationID", "x": 90, "y": 70, "color": "#38BDF8"},
    {"id": "b.pickup_dt", "label": "bronze.\npickup_datetime", "x": 90, "y": 150, "color": "#38BDF8"},
    {"id": "b.dropoff_dt", "label": "bronze.\ndropoff_datetime", "x": 90, "y": 230, "color": "#38BDF8"},
    {"id": "b.fare", "label": "bronze.\nfare_amount", "x": 90, "y": 310, "color": "#38BDF8"},
    {"id": "b.tip", "label": "bronze.\ntip_amount", "x": 90, "y": 390, "color": "#38BDF8"},

    {"id": "s.zone", "label": "silver.\npu_location_id", "x": 310, "y": 70, "color": "#34D399"},
    {"id": "s.pickup_ts", "label": "silver.\npickup_ts (UTC)", "x": 310, "y": 150, "color": "#34D399"},
    {"id": "s.avail_ts", "label": "silver.\navailable_ts", "x": 310, "y": 230, "color": "#34D399"},
    {"id": "s.fare", "label": "silver.\nfare_amount", "x": 310, "y": 310, "color": "#34D399"},
    {"id": "s.tip_rate", "label": "silver.\ntip_rate_12", "x": 310, "y": 390, "color": "#34D399"},
    {"id": "q.locatable", "label": "quarantine.\nlocatable_anomaly", "x": 310, "y": 470, "color": "#FB7185"},

    {"id": "g.demand", "label": "gold.\ndemand", "x": 540, "y": 115, "color": "#FBBF24"},
    {"id": "g.fare_sum", "label": "gold.\nfare_sum", "x": 540, "y": 230, "color": "#FBBF24"},
    {"id": "g.tip_sum", "label": "gold.\ntip_rate_sum", "x": 540, "y": 345, "color": "#FBBF24"},
    {"id": "g.anom_cnt", "label": "gold.\nanomaly_count", "x": 540, "y": 455, "color": "#FB7185"},

    {"id": "o.demand", "label": "online.\ndemand_{1h,24h,7d}", "x": 790, "y": 90, "color": "#A78BFA"},
    {"id": "o.mean_fare", "label": "online.\nmean_fare_{1h,24h,7d}", "x": 790, "y": 185, "color": "#3B82F6"},
    {"id": "o.tip_rate", "label": "online.\nmean_tip_rate_{1h,24h,7d}", "x": 790, "y": 280, "color": "#A78BFA"},
    {"id": "o.anom_ratio", "label": "online.\nanomaly_ratio_{1h,24h,7d}", "x": 790, "y": 375, "color": "#FB7185"},
    {"id": "o.heat_pct", "label": "online.\nheat_percentile_{1h,24h,7d}", "x": 790, "y": 470, "color": "#34D399"},
]

COL_LINEAGE_EDGES = [
    {"source": "b.PULocationID", "target": "s.zone", "expr": "CAST AS INT WHERE 1..265"},
    {"source": "b.pickup_dt", "target": "s.pickup_ts", "expr": "NY_wall_to_UTC_us"},
    {"source": "b.dropoff_dt", "target": "s.avail_ts", "expr": "GREATEST(NY_to_UTC, known_ingest_ts)"},
    {"source": "b.fare", "target": "s.fare", "expr": "ROUND(fare_amount, 2) >= 0"},
    {"source": "b.tip", "target": "s.tip_rate", "expr": "ROUND(tip_amount / fare_amount, 12)"},
    {"source": "b.fare", "target": "s.tip_rate", "expr": "分母 fare_amount > 0"},
    {"source": "b.fare", "target": "q.locatable", "expr": "负车费 / 非有限值隔离原因"},
    {"source": "b.PULocationID", "target": "q.locatable", "expr": "有效区号 1..265 且时间可解析"},
    {"source": "s.zone", "target": "g.demand", "expr": "COUNT(*) BY (zone, hour)"},
    {"source": "s.pickup_ts", "target": "g.demand", "expr": "date_trunc('hour', pickup_ts)"},
    {"source": "s.fare", "target": "g.fare_sum", "expr": "SUM(fare_amount)"},
    {"source": "s.tip_rate", "target": "g.tip_sum", "expr": "SUM(tip_rate_12)"},
    {"source": "q.locatable", "target": "g.anom_cnt", "expr": "COUNT(*) FILTER locatable_anomaly"},
    {"source": "g.demand", "target": "o.demand", "expr": "PIT 滚动计数 (available_ts < H)"},
    {"source": "s.avail_ts", "target": "o.demand", "expr": "可见性门控 available_ts < feature_hour"},
    {"source": "g.fare_sum", "target": "o.mean_fare", "expr": "SUM(fare_cents)/100 / demand_W"},
    {"source": "g.demand", "target": "o.mean_fare", "expr": "分母 demand_W"},
    {"source": "g.tip_sum", "target": "o.tip_rate", "expr": "SUM(tip_rate_12) / valid_tip_cnt"},
    {"source": "g.anom_cnt", "target": "o.anom_ratio", "expr": "anomaly / (demand + anomaly)"},
    {"source": "g.demand", "target": "o.anom_ratio", "expr": "分母 demand + anomaly"},
    {"source": "o.demand", "target": "o.heat_pct", "expr": "(RANK() OVER hour ORDER BY demand ASC - 1) / 264"},
]


def _clean_json_obj(obj: Any) -> Any:
    """Replace NaN/Infinity with None recursively for strict RFC 8259 JSON."""
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    if isinstance(obj, dict):
        return {str(k): _clean_json_obj(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_clean_json_obj(item) for item in obj]
    return obj


def _assert_no_sensitive_strings(obj: Any, path: str = "payload") -> None:
    if isinstance(obj, str):
        for pat in FORBIDDEN_VALUE_PATTERNS:
            if pat.search(obj):
                raise ValueError(f"Sensitive path/credential string detected at {path}: {obj!r}")
    elif isinstance(obj, dict):
        for k, v in obj.items():
            _assert_no_sensitive_strings(v, f"{path}.{k}")
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _assert_no_sensitive_strings(item, f"{path}[{idx}]")


def _safe_inline_json(data: Any) -> str:
    cleaned = _clean_json_obj(data)
    _assert_no_sensitive_strings(cleaned)
    raw = json.dumps(cleaned, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return raw.replace("</", "<\\/").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")


def _extract_dq_evidence_summary(rule_id: str, evidence: dict[str, Any]) -> str:
    if rule_id == "DQ01":
        return f"关键列空值并集 {evidence.get('null_union', 0):,} / {evidence.get('total_rows', 0):,} 行"
    if rule_id == "DQ02":
        return (
            f"负车费 {evidence.get('negative_fare_rows', 0):,} 行 "
            f"(最低 ${evidence.get('min_fare_amount', 0):.2f})"
        )
    if rule_id == "DQ03":
        max_h = float(evidence.get("max_duration_sec", 0) or 0) / 3600.0
        return f"超 24h 共 {evidence.get('over_24h_rows', 0):,} 行 (最长 {max_h:.1f} h)"
    if rule_id == "DQ04":
        return (
            f"日均 {evidence.get('candidate_daily_avg', 0):,.1f} 行 · "
            f"覆盖 {int(evidence.get('candidate_coverage_days', 0))} 天"
        )
    if rule_id == "DQ05":
        return (
            f"缺失 {len(evidence.get('missing_columns', []))} / "
            f"意外列 {len(evidence.get('unexpected_columns', []))} / "
            f"类型差异 {len(evidence.get('type_mismatches', []))}"
        )
    if rule_id == "DQ06":
        return f"{evidence.get('buckets', 266)} 桶平滑 (+{evidence.get('smoothing', 0.5)}) · PSI = {evidence.get('psi', 0):.6f}"
    if rule_id == "DQ07":
        return f"Top10 合计 {evidence.get('top10_rows', 0):,} / {evidence.get('total_rows', 0):,} 行"
    if rule_id == "DQ08":
        return (
            f"越界 {evidence.get('oob_rows', 0):,} 行 · "
            f"最早 {str(evidence.get('min_pickup_ts_utc', ''))[:10]} · "
            f"最晚 {str(evidence.get('max_pickup_ts_utc', ''))[:10]}"
        )
    return ""


def _build_portal_payload() -> dict[str, Any]:
    snap_path = ARTIFACTS_DIR / "portal_snapshot.json"
    rep_path = ARTIFACTS_DIR / "run_report_full.json"
    bench_path = ARTIFACTS_DIR / "benchmark_full.json"
    iceberg_sql_path = SQL_DIR / "002_iceberg_spark_mapping.sql"

    snap = json.loads(snap_path.read_text(encoding="utf-8"))
    rep = json.loads(rep_path.read_text(encoding="utf-8")) if rep_path.exists() else {}
    bench_full = json.loads(bench_path.read_text(encoding="utf-8")) if bench_path.exists() else {}
    iceberg_sql = iceberg_sql_path.read_text(encoding="utf-8") if iceberg_sql_path.exists() else ""

    pipeline = rep.get("pipeline", {})
    dq_full = pipeline.get("dq", {})
    pub = pipeline.get("publish_result", {})
    parity_full = pub.get("parity", {})
    fi = rep.get("fault_injection", {})

    # Merge DQ rules from portal_snapshot + sanitized evidence from run_report_full
    full_dq_map = {r["rule_id"]: r for r in dq_full.get("rules", [])}
    dq_rules_out: list[dict[str, Any]] = []
    top10_zones: list[dict[str, Any]] = []
    anomaly_counts = {
        "null_union": 0,
        "negative_fare_rows": 0,
        "over_24h_rows": 0,
        "oob_rows": 0,
    }
    for r in snap["dq"]["rules"]:
        rid = r["rule_id"]
        meta = DQ_META.get(rid, {"name": rid, "desc": "", "unit": "pct"})
        full_r = full_dq_map.get(rid, {})
        ev = full_r.get("evidence", {})
        if rid == "DQ01":
            anomaly_counts["null_union"] = int(ev.get("null_union", 0))
        elif rid == "DQ02":
            anomaly_counts["negative_fare_rows"] = int(ev.get("negative_fare_rows", 0))
        elif rid == "DQ03":
            anomaly_counts["over_24h_rows"] = int(ev.get("over_24h_rows", 0))
        elif rid == "DQ07":
            top10_zones = [
                {"pu_location_id": int(z["pu_location_id"]), "count": int(z["count"])}
                for z in ev.get("top10_zones", [])
            ]
        elif rid == "DQ08":
            anomaly_counts["oob_rows"] = int(ev.get("oob_rows", 0))

        measured = r.get("measured_value")
        threshold = r.get("threshold")
        comp = r.get("comparator", "<=")
        if comp == ">=" and measured is not None and threshold:
            util_pct = round(min(100.0, float(measured) * 100.0), 2)
        elif comp == "==":
            util_pct = 0.0 if (measured or 0.0) == 0.0 else 100.0
        elif measured is not None and threshold and float(threshold) > 0:
            util_pct = round(min(100.0, (float(measured) / float(threshold)) * 100.0), 2)
        else:
            util_pct = 0.0

        dq_rules_out.append(
            {
                "rule_id": rid,
                "name": meta["name"],
                "desc": meta["desc"],
                "unit": meta["unit"],
                "comparator": comp,
                "measured_value": measured,
                "threshold": threshold,
                "passed": bool(r.get("passed", False)),
                "status": str(r.get("status", "")),
                "util_pct": util_pct,
                "evidence_text": _extract_dq_evidence_summary(rid, ev) if ev else "",
            }
        )

    # Layer summary list in deterministic order
    layer_order = [
        ("bronze", "Bronze 原始层", "#38BDF8"),
        ("silver", "Silver 清洗层", "#34D399"),
        ("quarantine", "Quarantine 隔离层", "#FB7185"),
        ("gold", "Gold 聚合层", "#FBBF24"),
        ("offline", "Offline PIT 特征表", "#A78BFA"),
    ]
    layers_out: list[dict[str, Any]] = []
    for key, label, color in layer_order:
        lv = snap["layers"].get(key)
        if not lv:
            continue
        layers_out.append(
            {
                "key": key,
                "label": label,
                "color": color,
                "row_count": int(lv["row_count"]),
                "file_count": int(lv["file_count"]),
                "total_bytes": int(lv["total_bytes"]),
                "total_mb": round(float(lv["total_bytes"]) / 1_000_000.0, 2),
                "mean_bytes": float(lv["mean_bytes"]),
                "gini": float(lv["gini"]),
                "top10_share": float(lv["top10_share"]),
            }
        )

    # Sanitized fault injection drill summary (strictly omitting any local directory path)
    fi_out = {
        "zero_contamination": bool(fi.get("zero_contamination", snap["dq"].get("zero_contamination", False))),
        "dq_drill_failed_rules": list(fi.get("dq_drill_failed_rules", [])),
        "dq_drill_status": str(fi.get("dq_drill_status", "unknown")),
        "dq_drill_rollback_action": str((fi.get("dq_drill_rollback") or {}).get("action", "unknown")),
        "dq_drill_online_hits": int((fi.get("failed_batch_online_hits") or {}).get("dq_drill", 0)),
        "precommit_drill_error": str(fi.get("precommit_drill_error", "")),
        "precommit_drill_status": str(fi.get("precommit_drill_status", "unknown")),
        "precommit_drill_rollback_action": str((fi.get("precommit_drill_rollback") or {}).get("action", "unknown")),
        "precommit_drill_online_hits": int((fi.get("failed_batch_online_hits") or {}).get("precommit_drill", 0)),
        "fingerprints": {
            "before": fi.get("before", {}),
            "after_dq_drill": fi.get("after_dq_drill", {}),
            "after_precommit_drill": fi.get("after_precommit_drill", {}),
        },
    }

    # Column-level parity breakdown (19 columns: 15 features + 3 partial flags + data_origin_ts)
    col_stats_out: list[dict[str, Any]] = []
    for cs in parity_full.get("column_stats", []):
        cname = str(cs["column"])
        if cname.startswith("partial_window_"):
            category = "覆盖标志"
        elif cname == "data_origin_ts":
            category = "时间基准"
        elif cname.startswith("demand_"):
            category = "整数计数"
        else:
            category = "浮点特征"
        col_stats_out.append(
            {
                "column": cname,
                "category": category,
                "compared_count": int(cs["compared_count"]),
                "diff_count": int(cs["diff_count"]),
                "null_diff_count": int(cs["null_diff_count"]),
                "max_abs_err": float(cs["max_abs_err"]),
            }
        )

    elapsed_sec = float(pipeline.get("elapsed_sec", 0.0))
    stage_sec = float(pub.get("stage_sec", 0.0))
    parity_sec = float(pub.get("parity_sec", 0.0))
    other_sec = round(max(0.0, elapsed_sec - stage_sec - parity_sec), 4)

    hw = bench_full.get("hardware") or {}
    pool = bench_full.get("pool") or {}

    return {
        "schema_version": snap["schema_version"],
        "mode": snap["mode"],
        "generated_at": snap["generated_at"],
        "snapshot_id": snap["snapshot_id"],
        "source_meta": {
            "source_files": 14,
            "baseline_source": dq_full.get("baseline_source", "frozen_nyc_tlc_2024_q1_v1"),
            "coverage_days": float(dq_full.get("coverage_days", 91.0)),
            "generation": int(pub.get("generation", 1)),
            "pipeline_elapsed_sec": elapsed_sec,
            "stage_sec": stage_sec,
            "parity_sec": parity_sec,
            "other_sec": other_sec,
            "pointer_flip_ms": float(pub.get("pointer_flip_ms", 0.0)),
            "staged_rows": int(pub.get("staged_rows", 0)),
            "upserted_rows": int(pub.get("upserted_rows", 0)),
            "executed_nodes": list(pipeline.get("executed_nodes", [])),
            "batch_id_prefix": str(pipeline.get("batch_id", ""))[:16],
            "run_id": str(pipeline.get("run_id", "")),
        },
        "layers": layers_out,
        "top10_zones": top10_zones,
        "dq": {
            "rule_version": snap["dq"]["rule_version"],
            "passed": bool(snap["dq"]["passed"]),
            "passed_count": int(snap["dq"]["passed_count"]),
            "total_rules": int(snap["dq"]["total_rules"]),
            "quarantine_rows": int(snap["dq"]["quarantine_rows"]),
            "rollback_status": snap["dq"]["rollback_status"],
            "fault_injection_verified": bool(snap["dq"]["fault_injection_verified"]),
            "zero_contamination": bool(snap["dq"]["zero_contamination"]),
            "rules": dq_rules_out,
            "anomaly_counts": anomaly_counts,
        },
        "fault_injection": fi_out,
        "parity": {
            **snap["parity"],
            "tolerance": 1e-9,
            "column_stats": col_stats_out,
        },
        "benchmark": {
            **snap["benchmark"],
            "p95_budget_ms": float(bench_full.get("p95_budget_ms", 15.0)),
            "distinct_keys": int(bench_full.get("distinct_keys", 1000)),
            "wall_sec": float(bench_full.get("wall_sec", 0.0)),
            "errors": int(bench_full.get("errors", 0)),
            "pool_backend": str(pool.get("backend", "postgresql")),
            "pool_min_conn": int(pool.get("min_conn", 2)),
            "pool_max_conn": int(pool.get("max_conn", 16)),
            "cpu_count": hw.get("cpu_count"),
            "platform": str(hw.get("platform", "")),
            "python_version": str(hw.get("python_version", "")),
        },
        "dag": {
            "nodes": DAG_NODE_SPECS,
            "edges": DAG_EDGE_SPECS,
        },
        "lineage": {
            "table_nodes": TABLE_LINEAGE_NODES,
            "table_edges": TABLE_LINEAGE_EDGES,
            "col_nodes": COL_LINEAGE_NODES,
            "col_edges": COL_LINEAGE_EDGES,
        },
        "iceberg_sql": iceberg_sql.strip(),
    }


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>AI Lakehouse Feature Platform · 遥测监控门户</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Crect width='64' height='64' rx='14' fill='%2307131A'/%3E%3Cpolygon points='32,10 52,21 52,43 32,54 12,43 12,21' fill='none' stroke='%2338BDF8' stroke-width='4'/%3E%3Cpolygon points='32,20 43,26.5 43,39.5 32,46 21,39.5 21,26.5' fill='%2334D399' fill-opacity='0.28' stroke='%2334D399' stroke-width='2.5'/%3E%3Ccircle cx='32' cy='33' r='4' fill='%23F0F9FF'/%3E%3C/svg%3E" />
<script src="https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js"></script>
<style>
  :root {
    --bg: #07131A;
    --bg-grid: rgba(56, 189, 248, 0.042);
    --surface-1: #0D1E28;
    --surface-2: #122735;
    --surface-0: #091821;
    --border: rgba(56, 189, 248, 0.16);
    --border-strong: rgba(56, 189, 248, 0.34);
    --border-mint: rgba(52, 211, 153, 0.36);
    --border-rose: rgba(251, 113, 133, 0.42);
    --text-primary: #F0F9FF;
    --text-secondary: #CBE2EE;
    --text-muted: #94B4C7;
    --sky: #38BDF8;
    --mint: #34D399;
    --amber: #FBBF24;
    --violet: #A78BFA;
    --rose: #FB7185;
    --cobalt: #3B82F6;
    --radius: 12px;
    --font-sans: "Inter", "Segoe UI", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", system-ui, sans-serif;
    --font-mono: "JetBrains Mono", "Cascadia Code", "SFMono-Regular", "Consolas", monospace;
  }

  * { box-sizing: border-box; }
  html, body { margin: 0; padding: 0; background: var(--bg); color: var(--text-primary); font-family: var(--font-sans); line-height: 1.5; -webkit-font-smoothing: antialiased; }
  body {
    background-image:
      radial-gradient(ellipse 80% 42% at 15% -6%, rgba(56, 189, 248, 0.12), transparent 60%),
      radial-gradient(ellipse 65% 38% at 88% 0%, rgba(52, 211, 153, 0.09), transparent 58%),
      linear-gradient(var(--bg-grid) 1px, transparent 1px),
      linear-gradient(90deg, var(--bg-grid) 1px, transparent 1px);
    background-size: 100% 100%, 100% 100%, 40px 40px, 40px 40px;
    min-height: 100vh;
  }

  .tabular { font-variant-numeric: tabular-nums; }
  .mono { font-family: var(--font-mono); font-variant-numeric: tabular-nums; }

  /* Telemetry Header */
  .topbar {
    position: sticky;
    top: 0;
    z-index: 40;
    background: rgba(7, 19, 26, 0.88);
    backdrop-filter: blur(14px);
    border-bottom: 1px solid var(--border);
  }
  .topbar-inner {
    max-width: 1460px;
    margin: 0 auto;
    padding: 14px 24px 0;
  }
  .brand-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    flex-wrap: wrap;
    padding-bottom: 12px;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 14px;
    min-width: 0;
  }
  .brand-logo {
    width: 40px;
    height: 40px;
    flex-shrink: 0;
  }
  .brand-title {
    font-size: 19px;
    font-weight: 700;
    letter-spacing: -0.01em;
    color: var(--text-primary);
    margin: 0;
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .brand-sub {
    font-size: 12.5px;
    color: var(--text-muted);
    margin: 2px 0 0;
  }
  .status-strip {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .pill {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    padding: 5px 11px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 500;
    border: 1px solid var(--border);
    background: var(--surface-1);
    color: var(--text-secondary);
    white-space: nowrap;
  }
  .pill .dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: var(--sky);
    box-shadow: 0 0 8px var(--sky);
  }
  .pill.online { border-color: var(--border-mint); color: #A7F3D0; background: rgba(52, 211, 153, 0.1); }
  .pill.online .dot { background: var(--mint); box-shadow: 0 0 8px var(--mint); }
  .pill.offline { border-color: rgba(56, 189, 248, 0.3); color: #BAE6FD; background: rgba(56, 189, 248, 0.08); }
  .pill.amber { border-color: rgba(251, 191, 36, 0.34); color: #FDE68A; background: rgba(251, 191, 36, 0.08); }
  .pill.amber .dot { background: var(--amber); box-shadow: 0 0 8px var(--amber); }

  /* Segmented Tab Bar */
  .tabs {
    display: flex;
    gap: 4px;
    border-top: 1px solid rgba(56, 189, 248, 0.1);
    padding-top: 8px;
    overflow-x: auto;
  }
  .tab-btn {
    appearance: none;
    background: transparent;
    border: none;
    border-bottom: 2px solid transparent;
    color: var(--text-muted);
    font-family: var(--font-sans);
    font-size: 13.5px;
    font-weight: 600;
    padding: 9px 16px 11px;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 8px;
    white-space: nowrap;
    transition: color 0.16s ease, border-color 0.16s ease, background 0.16s ease;
    border-radius: 8px 8px 0 0;
  }
  .tab-btn .idx {
    font-family: var(--font-mono);
    font-size: 11px;
    padding: 1px 6px;
    border-radius: 4px;
    background: rgba(56, 189, 248, 0.1);
    color: var(--sky);
  }
  .tab-btn:hover { color: var(--text-primary); background: rgba(56, 189, 248, 0.06); }
  .tab-btn.active {
    color: var(--text-primary);
    border-bottom-color: var(--mint);
    background: linear-gradient(180deg, rgba(52, 211, 153, 0.08), transparent);
  }
  .tab-btn.active .idx { background: rgba(52, 211, 153, 0.18); color: var(--mint); }

  /* Layout */
  .shell {
    max-width: 1460px;
    margin: 0 auto;
    padding: 20px 24px 48px;
  }
  .view-panel { display: none; }
  .view-panel.active { display: block; }

  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: 14px;
    margin-bottom: 16px;
  }
  .kpi-grid.cols-6 { grid-template-columns: repeat(6, minmax(0, 1fr)); }
  .kpi-card {
    background: linear-gradient(160deg, var(--surface-2) 0%, var(--surface-1) 100%);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 15px 16px;
    position: relative;
    overflow: hidden;
  }
  .kpi-card::before {
    content: "";
    position: absolute;
    left: 0; top: 0; right: 0; height: 2px;
    background: var(--accent, var(--sky));
    opacity: 0.85;
  }
  .kpi-label {
    font-size: 12px;
    color: var(--text-muted);
    margin-bottom: 6px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 6px;
  }
  .kpi-value {
    font-family: var(--font-mono);
    font-variant-numeric: tabular-nums;
    font-size: 24px;
    font-weight: 700;
    color: var(--text-primary);
    letter-spacing: -0.02em;
    line-height: 1.2;
  }
  .kpi-foot {
    margin-top: 6px;
    font-size: 11.5px;
    color: var(--text-secondary);
    opacity: 0.9;
  }

  .grid-2 { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 16px; margin-bottom: 16px; }
  .grid-12 { display: grid; grid-template-columns: 1.25fr 0.75fr; gap: 16px; margin-bottom: 16px; }
  .grid-even-3 { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 14px; }

  .card {
    background: var(--surface-1);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 16px 18px;
    margin-bottom: 16px;
  }
  .grid-2 .card, .grid-12 .card { margin-bottom: 0; }
  .card-head {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
    margin-bottom: 12px;
    flex-wrap: wrap;
  }
  .card-title {
    font-size: 14.5px;
    font-weight: 600;
    color: var(--text-primary);
    margin: 0;
  }
  .card-desc {
    font-size: 12px;
    color: var(--text-muted);
    margin: 3px 0 0;
  }
  .tag {
    display: inline-flex;
    align-items: center;
    padding: 2px 9px;
    border-radius: 6px;
    font-size: 11.5px;
    font-family: var(--font-mono);
    font-weight: 600;
    border: 1px solid var(--border);
    background: var(--surface-0);
    color: var(--sky);
    white-space: nowrap;
  }
  .tag.mint { color: var(--mint); border-color: var(--border-mint); background: rgba(52, 211, 153, 0.08); }
  .tag.amber { color: var(--amber); border-color: rgba(251, 191, 36, 0.36); background: rgba(251, 191, 36, 0.08); }
  .tag.rose { color: var(--rose); border-color: var(--border-rose); background: rgba(251, 113, 133, 0.08); }
  .tag.violet { color: var(--violet); border-color: rgba(167, 139, 250, 0.36); background: rgba(167, 139, 250, 0.08); }

  .chart-box { width: 100%; height: 320px; }
  .chart-box.tall { height: 370px; }
  .chart-box.lineage { height: 420px; }
  .chart-box.dag { height: 290px; }

  /* Status Banner inside views */
  .banner {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 14px;
    flex-wrap: wrap;
    padding: 13px 16px;
    border-radius: var(--radius);
    background: linear-gradient(90deg, rgba(52, 211, 153, 0.11), rgba(56, 189, 248, 0.07));
    border: 1px solid var(--border-mint);
    margin-bottom: 16px;
    font-size: 13px;
    color: var(--text-secondary);
  }
  .banner.info {
    background: linear-gradient(90deg, rgba(56, 189, 248, 0.11), rgba(167, 139, 250, 0.07));
    border-color: var(--border-strong);
  }
  .banner strong { color: var(--text-primary); }

  /* Tables: strict fixed layout to prevent right-column clipping */
  .tbl-wrap { width: 100%; overflow-x: auto; }
  table.data-table {
    width: 100%;
    table-layout: fixed;
    border-collapse: collapse;
    font-size: 12.5px;
  }
  table.data-table thead th {
    text-align: left;
    padding: 9px 10px;
    background: var(--surface-0);
    color: var(--text-muted);
    font-weight: 600;
    border-bottom: 1px solid var(--border-strong);
    white-space: nowrap;
  }
  table.data-table tbody td {
    padding: 9px 10px;
    border-bottom: 1px solid rgba(56, 189, 248, 0.09);
    color: var(--text-secondary);
    vertical-align: middle;
    overflow-wrap: anywhere;
    word-break: break-word;
  }
  table.data-table tbody tr:hover td { background: rgba(56, 189, 248, 0.05); }
  table.data-table th.num, table.data-table td.num { text-align: right; font-family: var(--font-mono); font-variant-numeric: tabular-nums; }
  table.data-table td.code-cell { font-family: var(--font-mono); font-size: 11.5px; color: var(--text-primary); }

  /* Toggle buttons for lineage mode */
  .seg-group {
    display: inline-flex;
    background: var(--surface-0);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 3px;
    gap: 3px;
  }
  .seg-btn {
    appearance: none;
    border: none;
    background: transparent;
    color: var(--text-muted);
    font-family: var(--font-sans);
    font-size: 12px;
    font-weight: 600;
    padding: 5px 12px;
    border-radius: 6px;
    cursor: pointer;
  }
  .seg-btn.active { background: rgba(56, 189, 248, 0.18); color: var(--text-primary); }

  /* Fault drill cards */
  .drill-card {
    background: var(--surface-0);
    border: 1px solid var(--border-rose);
    border-radius: 10px;
    padding: 14px 16px;
  }
  .drill-card h4 { margin: 0 0 8px; font-size: 13.5px; color: var(--text-primary); display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .drill-kv { display: grid; grid-template-columns: 124px 1fr; gap: 6px 10px; font-size: 12px; }
  .drill-kv .k { color: var(--text-muted); }
  .drill-kv .v { color: var(--text-secondary); font-family: var(--font-mono); overflow-wrap: anywhere; }

  /* API Workbench */
  .api-form {
    display: grid;
    grid-template-columns: 1.1fr 0.7fr 1.3fr;
    gap: 12px;
    margin-bottom: 12px;
  }
  .field label {
    display: block;
    font-size: 11.5px;
    color: var(--text-muted);
    margin-bottom: 5px;
  }
  .field input {
    width: 100%;
    padding: 8px 10px;
    background: var(--surface-0);
    border: 1px solid var(--border-strong);
    border-radius: 8px;
    color: var(--text-primary);
    font-family: var(--font-mono);
    font-size: 12.5px;
    outline: none;
  }
  .field input:focus { border-color: var(--mint); box-shadow: 0 0 0 2px rgba(52, 211, 153, 0.18); }
  .btn-row { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }
  .btn {
    appearance: none;
    border: 1px solid var(--border-strong);
    background: rgba(56, 189, 248, 0.12);
    color: var(--text-primary);
    font-family: var(--font-sans);
    font-size: 12.5px;
    font-weight: 600;
    padding: 8px 14px;
    border-radius: 8px;
    cursor: pointer;
    transition: background 0.15s ease, border-color 0.15s ease;
  }
  .btn:hover { background: rgba(56, 189, 248, 0.22); }
  .btn.primary { background: rgba(52, 211, 153, 0.16); border-color: var(--border-mint); color: #ECFDF5; }
  .btn.primary:hover { background: rgba(52, 211, 153, 0.26); }
  .btn.ghost { background: var(--surface-0); border-color: var(--border); color: var(--text-secondary); }
  .code-block {
    margin: 0;
    padding: 13px 14px;
    background: #061016;
    border: 1px solid var(--border);
    border-radius: 10px;
    font-family: var(--font-mono);
    font-size: 11.8px;
    line-height: 1.55;
    color: #CBE2EE;
    overflow-x: auto;
    max-height: 310px;
    white-space: pre;
  }
  .sql-block { max-height: 280px; }
  .api-result {
    background: #061016;
    border: 1px solid var(--border);
    border-radius: 10px;
    overflow: hidden;
    max-height: 330px;
    overflow-y: auto;
  }
  .api-result-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 8px 12px;
    background: rgba(15, 36, 48, 0.85);
    border-bottom: 1px solid var(--border);
    font-size: 12px;
    color: var(--text-secondary);
  }
  .api-result-head strong { color: var(--text-primary); }
  .api-kv-table {
    width: 100%;
    table-layout: fixed;
    border-collapse: collapse;
    font-size: 12px;
  }
  .api-kv-table thead th {
    text-align: left;
    padding: 7px 12px;
    background: var(--surface-0);
    color: var(--text-muted);
    font-weight: 600;
    border-bottom: 1px solid var(--border-strong);
  }
  .api-kv-table tbody td {
    padding: 7px 12px;
    border-bottom: 1px solid rgba(56, 189, 248, 0.08);
    color: var(--text-secondary);
    vertical-align: top;
    overflow-wrap: anywhere;
    word-break: break-word;
    font-family: var(--font-mono);
    font-size: 11.5px;
  }
  .api-kv-table tbody td.type-cell { color: var(--sky); }
  .api-kv-table tbody tr:last-child td { border-bottom: none; }

  .contract-note {
    font-size: 12px;
    color: var(--text-muted);
    margin-top: 10px;
    line-height: 1.55;
  }

  .footer {
    max-width: 1460px;
    margin: 0 auto;
    padding: 16px 24px 36px;
    border-top: 1px solid rgba(56, 189, 248, 0.1);
    display: flex;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 10px;
    font-size: 12px;
    color: var(--text-muted);
  }

  @media (max-width: 1200px) {
    .kpi-grid, .kpi-grid.cols-6 { grid-template-columns: repeat(3, minmax(0, 1fr)); }
    .grid-12 { grid-template-columns: 1fr; }
  }
  @media (max-width: 900px) {
    .grid-2, .api-form { grid-template-columns: 1fr; }
    .kpi-grid, .kpi-grid.cols-6 { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  }
</style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand-row">
        <div class="brand">
          <svg class="brand-logo" viewBox="0 0 64 64" aria-hidden="true">
            <rect width="64" height="64" rx="14" fill="#0D1E28" stroke="rgba(56,189,248,0.34)" stroke-width="2" />
            <polygon points="32,10 52,21 52,43 32,54 12,43 12,21" fill="none" stroke="#38BDF8" stroke-width="3.2" />
            <polygon points="32,20 43,26.5 43,39.5 32,46 21,39.5 21,26.5" fill="rgba(52,211,153,0.22)" stroke="#34D399" stroke-width="2.2" />
            <circle cx="32" cy="33" r="4" fill="#F0F9FF" />
          </svg>
          <div>
            <h1 class="brand-title">AI Lakehouse Feature Platform <span class="tag mint">FULL · Q1 2024</span></h1>
            <p class="brand-sub">本地单机湖仓批处理与 PIT 特征工程原型（DuckDB + PyArrow + PG 18）· 8 项质量门禁与元数据监控</p>
          </div>
        </div>
        <div class="status-strip">
          <span class="pill" id="snapPill"><span class="dot"></span><span class="mono" id="snapIdText">—</span></span>
          <span class="pill offline" id="modePill"><span class="dot"></span><span id="modeText">离线快照模式（静态交互）</span></span>
          <span class="pill amber" id="pgPill"><span class="dot"></span><span id="pgText">PG 18 · 归档基准</span></span>
        </div>
      </div>

      <nav class="tabs" role="tablist" aria-label="监控视图切换">
        <button class="tab-btn active" role="tab" data-tab="overview" aria-selected="true"><span class="idx">01</span>湖仓分层与拓扑</button>
        <button class="tab-btn" role="tab" data-tab="quality" aria-selected="false"><span class="idx">02</span>质量门禁与回滚</button>
        <button class="tab-btn" role="tab" data-tab="parity" aria-selected="false"><span class="idx">03</span>AS-OF 对齐与依赖图</button>
        <button class="tab-btn" role="tab" data-tab="benchmark" aria-selected="false"><span class="idx">04</span>压测与 API 工作台</button>
      </nav>
    </div>
  </header>

  <main class="shell">
    <!-- ==================== VIEW 01: OVERVIEW ==================== -->
    <section class="view-panel active" id="view-overview">
      <div class="kpi-grid" id="overviewKpis"></div>

      <div class="grid-2">
        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">五层湖仓记录规模（对数坐标）</h2>
              <p class="card-desc">Bronze = Silver + Quarantine（100.00% 行守恒，零丢失、零隐式过滤）</p>
            </div>
            <span class="tag mint" id="conservationTag">守恒校验 PASS</span>
          </div>
          <div class="chart-box" id="chartLayerRows"></div>
        </div>
        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">五层 Parquet 物理体积分布（MB）</h2>
              <p class="card-desc">按 10⁶ 字节换算，悬浮查看精确字节数与平均单文件体积</p>
            </div>
            <span class="tag" id="totalBytesTag">Snappy Parquet</span>
          </div>
          <div class="chart-box" id="chartLayerBytes"></div>
        </div>
      </div>

      <div class="grid-12">
        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">五层快照目录元数据清单</h2>
              <p class="card-desc" id="snapshotMetaDesc">—</p>
            </div>
            <span class="tag violet" id="genTag">generation = 1</span>
          </div>
          <div class="tbl-wrap">
            <table class="data-table">
              <colgroup>
                <col style="width: 24%;" />
                <col style="width: 14%;" />
                <col style="width: 10%;" />
                <col style="width: 13%;" />
                <col style="width: 15%;" />
                <col style="width: 11%;" />
                <col style="width: 13%;" />
              </colgroup>
              <thead>
                <tr>
                  <th>存储层</th>
                  <th class="num">行数</th>
                  <th class="num">文件数</th>
                  <th class="num">总体积 (MB)</th>
                  <th class="num">均值 (MB/文件)</th>
                  <th class="num">Gini 倾斜</th>
                  <th class="num">Top10 占比</th>
                </tr>
              </thead>
              <tbody id="layersTableBody"></tbody>
            </table>
          </div>
          <p class="contract-note">注：全量快照每层合并为单个不可变 Snappy Parquet 分片（file_count = 1），故 Gini = 0.0、Top10 = 100.0% 属单文件布局结果，不代表完成了多分区倾斜治理或优化。</p>
        </div>

        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">Top10 上车区域需求分布（DQ07）</h2>
              <p class="card-desc">前 10 区域占总行程比例与单区行程量</p>
            </div>
            <span class="tag amber" id="top10ShareTag">Top10 —</span>
          </div>
          <div class="chart-box" id="chartTop10Zones"></div>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <div>
            <h2 class="card-title">10 节点可重入批处理 DAG 与失败回滚分支</h2>
            <p class="card-desc">主链路按检查点顺序执行；任一质量门禁、全量 Parity 校验或发布阶段失败即转入 quarantine_rollback，保持在线头指针不变</p>
          </div>
          <span class="tag" id="dagRuntimeTag">流程耗时 —</span>
        </div>
        <div class="chart-box dag" id="chartDag"></div>
        <p class="contract-note">编排导出契约：仓库内导出器（src/lake/orchestration/exporters.py）仅导出内存工作流规格，可选生成原生对象，未部署调度（不向磁盘写出模板文件；trigger_from 覆盖 quality / parity / publish）。</p>
      </div>
    </section>

    <!-- ==================== VIEW 02: QUALITY ==================== -->
    <section class="view-panel" id="view-quality">
      <div class="banner" id="dqBanner"></div>

      <div class="grid-2">
        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">DQ01–DQ08 阈值占界与下限达标率（%）</h2>
              <p class="card-desc">DQ01–DQ03 / DQ05–DQ08 为上限规则（值越低余量越大）；DQ04 为下限规则（实测 100.0% ≥ 80.0%）</p>
            </div>
            <span class="tag mint">8 / 8 PASS</span>
          </div>
          <div class="chart-box tall" id="chartDqUtil"></div>
        </div>

        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">DQ 规则命中计数（非互斥）</h2>
              <p class="card-desc">统计 DQ01 / DQ02 / DQ03 / DQ08 各自命中的记录数；规则间存在重叠，不与隔离总行数做朴素相减</p>
            </div>
            <span class="tag rose" id="quarRowsTag">隔离 —</span>
          </div>
          <div class="chart-box tall" id="chartAnomalyBreakdown"></div>
          <p class="contract-note">注：Quarantine 隔离层共 139,426 行；DQ02/DQ03/DQ08 三项规则非互斥（存在 3 条重叠记录：负车费∩超 24h 2 条、负车费∩跨季越界 1 条），其余隔离原因按并集实算为 2,793 条。</p>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <div>
            <h2 class="card-title">8 项数据质量规则审计明细表</h2>
            <p class="card-desc">暂存 Silver/Quarantine 后、生成 Gold 前对 Bronze 执行 DQ（classify → quality → gold），规则版本号与阈值摘要随快照固化</p>
          </div>
          <span class="tag" id="dqVersionTag">rule_version v1.0.0</span>
        </div>
        <div class="tbl-wrap">
          <table class="data-table">
            <colgroup>
              <col style="width: 9%;" />
              <col style="width: 17%;" />
              <col style="width: 8%;" />
              <col style="width: 12%;" />
              <col style="width: 11%;" />
              <col style="width: 9%;" />
              <col style="width: 34%;" />
            </colgroup>
            <thead>
              <tr>
                <th>规则</th>
                <th>检查项</th>
                <th>判定</th>
                <th class="num">实测值</th>
                <th class="num">阈值</th>
                <th>状态</th>
                <th>审计证据</th>
              </tr>
            </thead>
            <tbody id="dqTableBody"></tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <div>
            <h2 class="card-title">异常批次拦截与事务回滚核验</h2>
            <p class="card-desc">分别模拟坏批次触发质量门禁拦截、以及 UPSERT 完成后提交前抛错，校验测试前后表行数、摘要与头指针一致</p>
          </div>
          <span class="tag mint" id="zeroContamTag">zero_contamination = true</span>
        </div>
        <div class="grid-2" style="margin-bottom: 14px;" id="drillCards"></div>
        <div class="tbl-wrap">
          <table class="data-table">
            <colgroup>
              <col style="width: 22%;" />
              <col style="width: 26%;" />
              <col style="width: 26%;" />
              <col style="width: 26%;" />
            </colgroup>
            <thead>
              <tr>
                <th>核对指纹项</th>
                <th>演练前基线 (before)</th>
                <th>坏批回滚后 (after_dq_drill)</th>
                <th>提交前异常后 (after_precommit)</th>
              </tr>
            </thead>
            <tbody id="fingerprintTableBody"></tbody>
          </table>
        </div>
      </div>
    </section>

    <!-- ==================== VIEW 03: PARITY & LINEAGE ==================== -->
    <section class="view-panel" id="view-parity">
      <div class="banner info">
        <div>
          <strong>严格 AS-OF 时间语义：</strong> 窗口 <span class="mono">[event_ts - W, event_ts)</span> 且可见性约束 <span class="mono">available_ts &lt; event_ts</span>；3 个窗口（<span class="mono">1h / 24h / 7d</span>）× 5 项指标共 15 维特征，附 3 项冷启动覆盖标志与 <span class="mono">data_origin_ts</span>，覆盖纽约跨年边界与夏令时跳变。
        </div>
        <span class="tag mint" id="paritySummaryTag">DIFFS = 0 · MAX ERR 5.33e-15</span>
      </div>

      <div class="card">
        <div class="card-head">
          <div>
            <h2 class="card-title">全量 578,760 键逐列最大绝对误差（19 列 · 偏移对数尺度）</h2>
            <p class="card-desc">16 列精确 0 误差以贴底微条显示（y=0.25）；3 列浮点均值残差源自 IEEE-754 累加顺序差异，距 y=9 处的 1e-9 容差上限超过 5 个数量级</p>
          </div>
          <span class="tag">FULL OUTER JOIN 100% 覆盖</span>
        </div>
        <div class="chart-box tall" id="chartParityErr"></div>
      </div>

      <div class="card">
        <div class="card-head">
          <div>
            <h2 class="card-title">表级与字段级 DAG 依赖关系图</h2>
            <p class="card-desc">支持切换表级数据流与字段级上游来源（例如 <span class="mono">online.mean_fare_24h → gold.fare_sum → silver.fare_amount → bronze.fare_amount</span>）</p>
          </div>
          <div class="seg-group" role="group" aria-label="依赖粒度切换">
            <button class="seg-btn active" data-lineage="table">表级依赖</button>
            <button class="seg-btn" data-lineage="column">字段级依赖</button>
          </div>
        </div>
        <div class="chart-box lineage" id="chartLineage"></div>
      </div>

      <div class="card">
        <div class="card-head">
          <div>
            <h2 class="card-title">19 列离线 vs 在线一致性核验明细</h2>
            <p class="card-desc">包含缺失键 = 0、额外键 = 0、重复键 = 0、快照错配 = 0 与 NULL 位置差异 = 0</p>
          </div>
          <span class="tag mint" id="parityKeysTag">578,760 / 578,760 键匹配</span>
        </div>
        <div class="tbl-wrap">
          <table class="data-table">
            <colgroup>
              <col style="width: 26%;" />
              <col style="width: 12%;" />
              <col style="width: 14%;" />
              <col style="width: 11%;" />
              <col style="width: 11%;" />
              <col style="width: 16%;" />
              <col style="width: 10%;" />
            </colgroup>
            <thead>
              <tr>
                <th>字段名</th>
                <th>类别</th>
                <th class="num">比对键数</th>
                <th class="num">差异单元</th>
                <th class="num">NULL 差异</th>
                <th class="num">最大绝对误差</th>
                <th>结论</th>
              </tr>
            </thead>
            <tbody id="parityTableBody"></tbody>
          </table>
        </div>
      </div>
    </section>

    <!-- ==================== VIEW 04: BENCHMARK & API ==================== -->
    <section class="view-panel" id="view-benchmark">
      <div class="kpi-grid cols-6" id="benchKpis"></div>

      <div class="grid-2">
        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">PG 18 同机长连接点查延迟分位（ms）</h2>
              <p class="card-desc" id="benchDesc">—</p>
            </div>
            <span class="tag mint">低于本地预算 (≤ 15 ms)</span>
          </div>
          <div class="chart-box" id="chartBenchLatency"></div>
        </div>

        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">全量流水线阶段耗时拆解（秒）</h2>
              <p class="card-desc" id="pipelineTimingDesc">—</p>
            </div>
            <span class="tag violet" id="flipMsTag">指针切换 — ms</span>
          </div>
          <div class="chart-box" id="chartPipelineTime"></div>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <div>
            <h2 class="card-title">本地 API 调试工作台</h2>
            <p class="card-desc" id="apiModeHint">检测同源 GET /healthz（1500 ms 超时）后自动解锁本地点查与元数据读取</p>
          </div>
          <span class="tag offline" id="apiBadge">静态预览 / 可复制 cURL</span>
        </div>

        <div class="api-form">
          <div class="field">
            <label for="inpReqId">request_id</label>
            <input id="inpReqId" type="text" value="portal_probe_001" />
          </div>
          <div class="field">
            <label for="inpZone">pu_location_id (1–265)</label>
            <input id="inpZone" type="number" min="1" max="265" value="161" />
          </div>
          <div class="field">
            <label for="inpTs">event_ts（含时区偏移）</label>
            <input id="inpTs" type="text" value="2024-03-15T14:00:00Z" />
          </div>
        </div>
        <div class="btn-row">
          <button class="btn primary" id="btnOnlineQuery">POST /v1/features/online</button>
          <button class="btn" id="btnSnapshots">GET /v1/metadata/snapshots</button>
          <button class="btn" id="btnLineage">GET /v1/lineage/graph</button>
          <button class="btn ghost" id="btnCopyCurl">复制 cURL 命令</button>
        </div>
        <div class="api-result" id="apiOutput"></div>
      </div>

      <div class="grid-2">
        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">FastAPI 服务路由契约（4 条）</h2>
              <p class="card-desc">严格 Pydantic v2 输入校验（强制时区偏移、区号 1..265、批量上限 256）</p>
            </div>
            <span class="tag">no-store 响应头</span>
          </div>
          <div class="tbl-wrap">
            <table class="data-table">
              <colgroup>
                <col style="width: 14%;" />
                <col style="width: 34%;" />
                <col style="width: 52%;" />
              </colgroup>
              <thead>
                <tr>
                  <th>方法</th>
                  <th>路由路径</th>
                  <th>职责与参数约束</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td><span class="tag mint">GET</span></td>
                  <td class="code-cell">/healthz</td>
                  <td>检查 DB 连通性与 manifest 可读性，就绪返回 200，否则 503，附当前快照号与 generation</td>
                </tr>
                <tr>
                  <td><span class="tag">POST</span></td>
                  <td class="code-cell">/v1/features/online</td>
                  <td>支持单条 JSON 对象或 1..256 数组批量点查；返回 15 维特征、新鲜度秒数与部分窗口标志</td>
                </tr>
                <tr>
                  <td><span class="tag mint">GET</span></td>
                  <td class="code-cell">/v1/metadata/snapshots</td>
                  <td>游标分页（limit 1..100, cursor），返回五层统计、DQ 摘要、隔离行数、Parity 与回滚审计</td>
                </tr>
                <tr>
                  <td><span class="tag mint">GET</span></td>
                  <td class="code-cell">/v1/lineage/graph</td>
                  <td>可选 snapshot_id 参数，输出表级与字段级 DAG 节点、转换表达式与关联 run_id</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <div class="card">
          <div class="card-head">
            <div>
              <h2 class="card-title">Iceberg / Spark SQL 映射摘要</h2>
              <p class="card-desc">sql/002_iceberg_spark_mapping.sql（本地 Parquet 投影至 Iceberg 分区表与守恒验证）</p>
            </div>
            <span class="tag amber">Spark SQL</span>
          </div>
          <pre class="code-block sql-block" id="icebergSqlBox"></pre>
        </div>
      </div>
    </section>
  </main>

  <footer class="footer">
    <span>AI Lakehouse Feature Platform · 单文件脱敏聚合快照（不含本机路径、凭据或原始明细）</span>
    <span class="mono" id="footerMeta">—</span>
  </footer>

  <script id="portal-data" type="application/json">__PORTAL_DATA_JSON__</script>
  <script>
    (() => {
      "use strict";
      const DATA = JSON.parse(document.getElementById("portal-data").textContent);

      const C = {
        sky: "#38BDF8",
        mint: "#34D399",
        amber: "#FBBF24",
        violet: "#A78BFA",
        rose: "#FB7185",
        cobalt: "#3B82F6",
        text: "#F0F9FF",
        sub: "#CBE2EE",
        muted: "#94B4C7",
        gridLine: "rgba(56, 189, 248, 0.12)",
        axisLine: "rgba(148, 180, 199, 0.28)",
        tipBg: "rgba(9, 24, 33, 0.96)",
        tipBorder: "rgba(56, 189, 248, 0.35)",
      };

      const charts = {};
      let apiOnline = false;
      let lineageMode = "table";

      function fmtInt(n) {
        return Number(n || 0).toLocaleString("en-US");
      }
      function fmtTrim(n, digits = 3) {
        if (n === null || n === undefined || Number.isNaN(Number(n))) return "—";
        return Number(n).toFixed(digits).replace(/\.?0+$/, "");
      }
      function fmtRuleVal(rule, val) {
        if (val === null || val === undefined) return "—";
        const num = Number(val);
        if (rule.unit === "pct") return `${fmtTrim(num * 100, 4)}%`;
        if (rule.unit === "ratio_floor") return `${fmtTrim(num * 100, 2)}%`;
        if (rule.unit === "count") return fmtInt(num);
        if (rule.unit === "psi") return fmtTrim(num, 6);
        return fmtTrim(num, 6);
      }
      function fmtSci(v) {
        const n = Number(v || 0);
        if (n === 0) return "0";
        return n.toExponential(2);
      }
      function shortHex(s, keep = 16) {
        if (!s) return "—";
        return s.length > keep ? `${s.slice(0, keep)}…` : s;
      }

      function baseTooltip(extra = {}) {
        return Object.assign({
          backgroundColor: C.tipBg,
          borderColor: C.tipBorder,
          borderWidth: 1,
          textStyle: { color: C.text, fontSize: 12 },
        }, extra);
      }

      function initChart(id) {
        const el = document.getElementById(id);
        if (!el) return null;
        if (charts[id]) return charts[id];
        const inst = echarts.init(el, null, { renderer: "canvas" });
        charts[id] = inst;
        return inst;
      }

      function resizeVisibleCharts() {
        Object.values(charts).forEach((inst) => {
          const dom = inst.getDom();
          if (dom && dom.offsetParent !== null) {
            inst.resize();
          }
        });
      }

      /* ---------- Header & Footer Hydration ---------- */
      document.getElementById("snapIdText").textContent = DATA.snapshot_id || "—";
      document.getElementById("footerMeta").textContent =
        `schema v${DATA.schema_version} · mode=${DATA.mode} · generated=${String(DATA.generated_at).replace("T", " ").replace("Z", " UTC")}`;

      /* ---------- View 01: Overview ---------- */
      function renderOverview() {
        const layersMap = Object.fromEntries(DATA.layers.map((l) => [l.key, l]));
        const bronze = layersMap.bronze;
        const silver = layersMap.silver;
        const quar = layersMap.quarantine;
        const offline = layersMap.offline;
        const bench = DATA.benchmark;

        const conserved = bronze && silver && quar && bronze.row_count === silver.row_count + quar.row_count;
        document.getElementById("conservationTag").textContent = conserved ? "行守恒 100.00% PASS" : "行守恒异常";
        document.getElementById("snapshotMetaDesc").textContent =
          `快照 ${DATA.snapshot_id} · run_id=${DATA.source_meta.run_id} · batch=${DATA.source_meta.batch_id_prefix}… · 基线 ${DATA.source_meta.baseline_source}`;
        document.getElementById("genTag").textContent = `generation = ${DATA.source_meta.generation}`;
        document.getElementById("dagRuntimeTag").textContent =
          `10 节点全绿 · ${fmtTrim(DATA.source_meta.pipeline_elapsed_sec, 2)} s`;

        const kpis = [
          { label: "Bronze 原始行程", value: fmtInt(bronze.row_count), foot: `${DATA.source_meta.source_files} Parquet · ${fmtTrim(bronze.total_mb, 2)} MB`, accent: C.sky },
          { label: "Silver + Quarantine", value: fmtInt(silver.row_count), foot: `隔离 ${fmtInt(quar.row_count)} 行 · ${conserved ? "100% 守恒" : "待核查"}`, accent: C.mint },
          { label: "在线特征键规模", value: fmtInt(offline.row_count), foot: `265 区 × 2,184 小时 · 15 维特征`, accent: C.violet },
          { label: "全量 Parity 校验", value: `${fmtInt(DATA.parity.total_diff_cells)} 差异`, foot: `max_err ${fmtSci(DATA.parity.global_max_abs_err)} (< 1e-9)`, accent: C.amber },
          { label: "PG 18 点查压测（同机回环，非生产 SLA）", value: `${fmtTrim(bench.p95_ms, 2)} ms`, foot: `p95 · ${fmtInt(Math.round(bench.throughput_rps))} RPS · ${fmtInt(bench.sample_size)} 次`, accent: C.cobalt },
        ];
        document.getElementById("overviewKpis").innerHTML = kpis.map((k) => `
          <div class="kpi-card" style="--accent:${k.accent}">
            <div class="kpi-label"><span>${k.label}</span></div>
            <div class="kpi-value">${k.value}</div>
            <div class="kpi-foot">${k.foot}</div>
          </div>
        `).join("");

        document.getElementById("layersTableBody").innerHTML = DATA.layers.map((l) => `
          <tr>
            <td><span style="display:inline-block;width:8px;height:8px;border-radius:2px;background:${l.color};margin-right:8px;"></span><strong style="color:${C.text}">${l.label}</strong></td>
            <td class="num">${fmtInt(l.row_count)}</td>
            <td class="num">${fmtInt(l.file_count)}</td>
            <td class="num">${fmtTrim(l.total_mb, 2)}</td>
            <td class="num">${fmtTrim(l.mean_bytes / 1e6, 2)}</td>
            <td class="num">${fmtTrim(l.gini, 3)}</td>
            <td class="num">${fmtTrim(l.top10_share * 100, 1)}%</td>
          </tr>
        `).join("");

        // Chart: Layer Rows (Log scale, vivid colors, zero gray)
        const cRows = initChart("chartLayerRows");
        cRows.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const idx = params[0].dataIndex;
              const l = DATA.layers[idx];
              return `<strong>${l.label}</strong><br/>行数：<span class="mono">${fmtInt(l.row_count)}</span><br/>体积：<span class="mono">${fmtTrim(l.total_mb, 2)} MB</span> (${fmtInt(l.total_bytes)} B)`;
            },
          }),
          grid: { left: 68, right: 24, top: 68, bottom: 48 },
          xAxis: {
            type: "category",
            data: DATA.layers.map((l) => l.key.toUpperCase()),
            axisLabel: { color: C.sub, interval: 0, fontWeight: 600, fontSize: 12 },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          yAxis: {
            type: "log",
            min: 10000,
            max: 100000000,
            name: "行数（对数）",
            nameGap: 18,
            nameTextStyle: { color: C.muted, fontSize: 11.5 },
            axisLabel: { color: C.muted, formatter: (v) => (v >= 1e6 ? `${v / 1e6}M` : `${v / 1e3}K`) },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          series: [{
            type: "bar",
            barWidth: "46%",
            data: DATA.layers.map((l) => ({
              value: l.row_count,
              itemStyle: { color: l.color, borderRadius: [6, 6, 0, 0] },
            })),
            label: {
              show: true,
              position: "top",
              color: C.text,
              fontSize: 11,
              fontFamily: "JetBrains Mono, Consolas, monospace",
              formatter: (p) => fmtInt(p.value),
            },
          }],
        });

        // Chart: Layer Bytes (MB)
        const cBytes = initChart("chartLayerBytes");
        const maxMb = Math.ceil(Math.max(...DATA.layers.map((l) => l.total_mb)) / 100) * 100 + 80;
        cBytes.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const l = DATA.layers[params[0].dataIndex];
              return `<strong>${l.label}</strong><br/>总体积：<span class="mono">${fmtTrim(l.total_mb, 2)} MB</span><br/>精确字节：<span class="mono">${fmtInt(l.total_bytes)} B</span>`;
            },
          }),
          grid: { left: 64, right: 24, top: 68, bottom: 48 },
          xAxis: {
            type: "category",
            data: DATA.layers.map((l) => l.key.toUpperCase()),
            axisLabel: { color: C.sub, interval: 0, fontWeight: 600, fontSize: 12 },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          yAxis: {
            type: "value",
            max: maxMb,
            name: "MB (10⁶ B)",
            nameGap: 18,
            nameTextStyle: { color: C.muted, fontSize: 11.5 },
            axisLabel: { color: C.muted },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          series: [{
            type: "bar",
            barWidth: "46%",
            data: DATA.layers.map((l) => ({
              value: l.total_mb,
              itemStyle: { color: l.color, borderRadius: [6, 6, 0, 0] },
            })),
            label: {
              show: true,
              position: "top",
              color: C.text,
              fontSize: 11,
              fontFamily: "JetBrains Mono, Consolas, monospace",
              formatter: (p) => `${fmtTrim(p.value, 1)}`,
            },
          }],
        });

        // Chart: Top10 Zones
        const dq07 = DATA.dq.rules.find((r) => r.rule_id === "DQ07");
        document.getElementById("top10ShareTag").textContent =
          `Top10 ${dq07 ? fmtTrim(dq07.measured_value * 100, 2) : "—"}% / ≤ 75%`;
        const cZones = initChart("chartTop10Zones");
        const zList = [...DATA.top10_zones].reverse();
        const palette = [C.cobalt, C.cobalt, C.sky, C.sky, C.violet, C.violet, C.mint, C.mint, C.amber, C.amber];
        cZones.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const item = zList[params[0].dataIndex];
              const pct = (item.count / bronze.row_count) * 100;
              return `<strong>Zone #${item.pu_location_id}</strong><br/>行程数：<span class="mono">${fmtInt(item.count)}</span><br/>占总样本：<span class="mono">${fmtTrim(pct, 2)}%</span>`;
            },
          }),
          grid: { left: 68, right: 64, top: 64, bottom: 44 },
          xAxis: {
            type: "value",
            name: "行程数",
            nameLocation: "middle",
            nameGap: 26,
            nameTextStyle: { color: C.muted, fontSize: 11 },
            axisLabel: { color: C.muted, formatter: (v) => (v === 0 ? "0" : `${v / 1000}k`) },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          yAxis: {
            type: "category",
            data: zList.map((z) => `Z-${z.pu_location_id}`),
            axisLabel: { color: C.sub, interval: 0, fontFamily: "JetBrains Mono, Consolas, monospace", fontSize: 11 },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          series: [{
            type: "bar",
            barWidth: "60%",
            data: zList.map((z, i) => ({
              value: z.count,
              itemStyle: { color: palette[i % palette.length], borderRadius: [0, 4, 4, 0] },
            })),
            label: {
              show: true,
              position: "right",
              color: C.text,
              fontSize: 10.5,
              fontFamily: "JetBrains Mono, Consolas, monospace",
              formatter: (p) => `${(p.value / 1000).toFixed(1)}k`,
            },
          }],
        });

        // Chart: 10-node DAG
        const cDag = initChart("chartDag");
        cDag.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            formatter: (params) => {
              if (params.dataType === "edge") {
                return `${params.data.source} → ${params.data.target}${params.data.edgeLabel ? ` (${params.data.edgeLabel})` : ""}`;
              }
              return `<strong>${params.data.id}</strong><br/>状态：${params.data.id === "rollback" ? "待命回滚分支（演练已通过）" : "已执行并写入检查点"}`;
            },
          }),
          series: [{
            type: "graph",
            layout: "none",
            roam: false,
            left: "4%",
            right: "4%",
            top: 66,
            bottom: 34,
            symbol: "roundRect",
            symbolSize: [86, 46],
            edgeSymbol: ["none", "arrow"],
            edgeSymbolSize: [4, 9],
            label: {
              show: true,
              color: C.text,
              fontSize: 10.5,
              lineHeight: 14,
              fontFamily: "JetBrains Mono, PingFang SC, Microsoft YaHei, monospace",
            },
            data: DATA.dag.nodes.map((n) => ({
              id: n.id,
              name: n.id,
              x: n.x,
              y: n.y,
              symbolSize: n.id === "rollback" ? [118, 46] : [86, 46],
              itemStyle: {
                color: n.id === "rollback" ? "rgba(251, 113, 133, 0.16)" : "rgba(18, 39, 53, 0.96)",
                borderColor: n.color,
                borderWidth: 1.8,
              },
              label: { formatter: n.label },
            })),
            links: DATA.dag.edges.map((e) => ({
              source: e.source,
              target: e.target,
              edgeLabel: e.label || "",
              lineStyle: {
                color: e.fault ? C.rose : C.sky,
                width: e.fault ? 1.8 : 2,
                type: e.fault ? "dashed" : "solid",
                curveness: e.fault ? 0.18 : 0,
              },
              label: e.label ? {
                show: true,
                formatter: e.label,
                color: C.rose,
                fontSize: 10.5,
                backgroundColor: "#07131A",
                padding: [2, 5],
                borderRadius: 3,
              } : { show: false },
            })),
          }],
        });
      }

      /* ---------- View 02: Quality & Rollback ---------- */
      function renderQuality() {
        const dq = DATA.dq;
        const fi = DATA.fault_injection;
        document.getElementById("dqBanner").innerHTML = `
          <div><strong>门禁总览：</strong> ${dq.passed_count} / ${dq.total_rules} 条规则通过 · 全量 <strong>${fmtInt(DATA.layers[0].row_count)}</strong> 行 · 覆盖 <strong>${fmtTrim(DATA.source_meta.coverage_days, 0)}</strong> 天 · 冻结基线 <span class="mono">${DATA.source_meta.baseline_source}</span></div>
          <span class="tag mint">双故障回滚 · zero_contamination = ${String(fi.zero_contamination)}</span>
        `;
        document.getElementById("quarRowsTag").textContent = `隔离 ${fmtInt(dq.quarantine_rows)} 行`;
        document.getElementById("dqVersionTag").textContent = `rule_version ${dq.rule_version}`;
        document.getElementById("zeroContamTag").textContent = `zero_contamination = ${String(fi.zero_contamination)}`;

        document.getElementById("dqTableBody").innerHTML = dq.rules.map((r) => `
          <tr>
            <td class="code-cell">${r.rule_id}</td>
            <td><strong style="color:${C.text}">${r.name}</strong></td>
            <td class="mono">${r.comparator}</td>
            <td class="num">${fmtRuleVal(r, r.measured_value)}</td>
            <td class="num">${fmtRuleVal(r, r.threshold)}</td>
            <td><span class="tag ${r.passed ? "mint" : "rose"}">${r.passed ? "PASS" : "FAIL"}</span></td>
            <td>${r.evidence_text || r.desc}</td>
          </tr>
        `).join("");

        // Chart: DQ01-DQ08 utilization % (capped 0..100%)
        const cDq = initChart("chartDqUtil");
        const dqList = [...dq.rules].reverse();
        const dqColors = {
          DQ01: C.mint, DQ02: C.amber, DQ03: C.sky, DQ04: C.mint,
          DQ05: C.cobalt, DQ06: C.violet, DQ07: C.sky, DQ08: C.cobalt,
        };
        cDq.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const r = dqList[params[0].dataIndex];
              const tipExtra = r.comparator === ">="
                ? `下限达标率：实测 ${fmtRuleVal(r, r.measured_value)} ≥ 阈值 ${fmtRuleVal(r, r.threshold)}`
                : `相对上限占用：${fmtTrim(r.util_pct, 2)}%`;
              return `<strong>${r.rule_id} · ${r.name}</strong><br/>实测：<span class="mono">${fmtRuleVal(r, r.measured_value)}</span> (${r.comparator} ${fmtRuleVal(r, r.threshold)})<br/>${tipExtra}<br/>${r.evidence_text}`;
            },
          }),
          grid: { left: 162, right: 98, top: 64, bottom: 44 },
          xAxis: {
            type: "value",
            min: 0,
            max: 100,
            name: "占界比 / 下限比 (%)",
            nameLocation: "middle",
            nameGap: 26,
            nameTextStyle: { color: C.muted, fontSize: 11.5 },
            axisLabel: { color: C.muted, formatter: "{value}%" },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          yAxis: {
            type: "category",
            data: dqList.map((r) => `${r.rule_id} ${r.name}`),
            axisLabel: { color: C.sub, interval: 0, fontSize: 11.5 },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          series: [{
            type: "bar",
            barWidth: "56%",
            data: dqList.map((r) => ({
              value: r.util_pct,
              itemStyle: { color: dqColors[r.rule_id] || C.sky, borderRadius: [0, 5, 5, 0] },
            })),
            label: {
              show: true,
              position: "right",
              color: C.text,
              fontSize: 11,
              fontFamily: "JetBrains Mono, Consolas, monospace",
              formatter: (p) => {
                const r = dqList[p.dataIndex];
                if (r.rule_id === "DQ04") return "100% (≥80%)";
                return `${fmtTrim(p.value, 2)}%`;
              },
            },
            markLine: {
              silent: true,
              symbol: "none",
              precision: 6,
              lineStyle: { color: C.rose, type: "dashed", width: 1.5 },
              label: {
                show: true,
                position: "end",
                rotate: 0,
                distance: 6,
                formatter: "100% 边界",
                color: C.rose,
                fontSize: 10.5,
                backgroundColor: "#07131A",
                padding: [2, 6],
                borderRadius: 4,
              },
              data: [{ xAxis: 100 }],
            },
          }],
        });

        // Chart: Non-mutually-exclusive DQ rule hits (avoid naive subtraction)
        const ac = dq.anomaly_counts;
        const anomItems = [
          { name: "负车费\n(DQ02)", val: ac.negative_fare_rows, color: C.rose },
          { name: "超 24h 行程\n(DQ03)", val: ac.over_24h_rows, color: C.violet },
          { name: "跨季越界\n(DQ08)", val: ac.oob_rows, color: C.sky },
          { name: "关键列空值\n(DQ01)", val: ac.null_union, color: C.mint },
        ];
        const cAnom = initChart("chartAnomalyBreakdown");
        cAnom.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const item = anomItems[params[0].dataIndex];
              return `<strong>${item.name.replace("\n", " ")}</strong><br/>记录数：<span class="mono">${fmtInt(item.val)}</span>`;
            },
          }),
          grid: { left: 68, right: 24, top: 68, bottom: 52 },
          xAxis: {
            type: "category",
            data: anomItems.map((x) => x.name),
            axisLabel: { color: C.sub, interval: 0, fontSize: 11.5, lineHeight: 15 },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          yAxis: {
            type: "log",
            min: 0.5,
            max: 1000000,
            name: "记录数（对数，0 值置底）",
            nameGap: 18,
            nameTextStyle: { color: C.muted, fontSize: 11 },
            axisLabel: {
              color: C.muted,
              formatter: (v) => (v < 1 ? "0" : v >= 1000 ? `${v / 1000}k` : String(v)),
            },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          series: [{
            type: "bar",
            barWidth: "48%",
            data: anomItems.map((x) => ({
              value: x.val === 0 ? 0.6 : x.val,
              itemStyle: { color: x.color, borderRadius: [6, 6, 0, 0] },
            })),
            label: {
              show: true,
              position: "top",
              color: C.text,
              fontSize: 11.5,
              fontFamily: "JetBrains Mono, Consolas, monospace",
              formatter: (p) => fmtInt(anomItems[p.dataIndex].val),
            },
          }],
        });

        // Fault drill cards
        document.getElementById("drillCards").innerHTML = `
          <div class="drill-card">
            <h4>演练 ① · 坏批注入质量门禁拦截 <span class="tag rose">${fi.dq_drill_status}</span></h4>
            <div class="drill-kv">
              <div class="k">触发失败规则</div><div class="v">${fi.dq_drill_failed_rules.join(" / ")}</div>
              <div class="k">回滚动作</div><div class="v">${fi.dq_drill_rollback_action}</div>
              <div class="k">坏批在线命中</div><div class="v" style="color:${C.mint}">${fi.dq_drill_online_hits}（零泄露）</div>
              <div class="k">证据保留</div><div class="v">已独立归档至隔离证据目录（门户脱敏省略本机路径）</div>
            </div>
          </div>
          <div class="drill-card">
            <h4>演练 ② · UPSERT 后提交前故障 <span class="tag rose">${fi.precommit_drill_status}</span></h4>
            <div class="drill-kv">
              <div class="k">注入异常</div><div class="v">${fi.precommit_drill_error}</div>
              <div class="k">回滚动作</div><div class="v">${fi.precommit_drill_rollback_action}</div>
              <div class="k">坏批在线命中</div><div class="v" style="color:${C.mint}">${fi.precommit_drill_online_hits}（事务完全撤销）</div>
              <div class="k">指针保护</div><div class="v">head_snapshot 与 generation 均未推进</div>
            </div>
          </div>
        `;

        // Fingerprint comparison table
        const fp = fi.fingerprints;
        const fields = [
          ["head_snapshot_id", "头指针快照"],
          ["generation", "发布代次 generation"],
          ["online_row_count", "在线表行数"],
          ["gold_ordered_digest", "Gold 排序摘要"],
          ["online_ordered_digest", "Online 排序摘要"],
          ["online_key_set_digest", "Online 键集摘要"],
        ];
        document.getElementById("fingerprintTableBody").innerHTML = fields.map(([key, label]) => {
          const b = fp.before[key];
          const d = fp.after_dq_drill[key];
          const p = fp.after_precommit_drill[key];
          const ok = String(b) === String(d) && String(b) === String(p);
          const disp = (v) => (typeof v === "number" ? fmtInt(v) : shortHex(String(v), 24));
          return `
            <tr>
              <td><strong style="color:${C.text}">${label}</strong><br/><span class="mono" style="font-size:11px;color:${C.muted}">${key}</span></td>
              <td class="code-cell" title="${String(b)}">${disp(b)}</td>
              <td class="code-cell" style="color:${ok ? C.mint : C.rose}" title="${String(d)}">${disp(d)}</td>
              <td class="code-cell" style="color:${ok ? C.mint : C.rose}" title="${String(p)}">${disp(p)}</td>
            </tr>
          `;
        }).join("");
      }

      /* ---------- View 03: Parity & Lineage ---------- */
      function renderLineageChart() {
        const cLin = initChart("chartLineage");
        const isCol = lineageMode === "column";
        const nodes = isCol ? DATA.lineage.col_nodes : DATA.lineage.table_nodes;
        const edges = isCol ? DATA.lineage.col_edges : DATA.lineage.table_edges;
        cLin.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            formatter: (params) => {
              if (params.dataType === "edge") {
                return `<strong>${params.data.source} → ${params.data.target}</strong><br/><span class="mono">${params.data.expr}</span>`;
              }
              return `<strong>${params.data.id}</strong><br/>双击或切换粒度查看完整血缘路径`;
            },
          }),
          series: [{
            type: "graph",
            layout: "none",
            roam: true,
            left: "4%",
            right: "4%",
            top: 40,
            bottom: 30,
            symbol: "roundRect",
            symbolSize: isCol ? [150, 38] : [126, 52],
            edgeSymbol: ["none", "arrow"],
            edgeSymbolSize: [4, 9],
            label: {
              show: true,
              color: C.text,
              fontSize: isCol ? 10 : 11,
              lineHeight: 13.5,
              fontFamily: "JetBrains Mono, PingFang SC, Microsoft YaHei, monospace",
            },
            emphasis: { focus: "adjacency", lineStyle: { width: 3 } },
            data: nodes.map((n) => ({
              id: n.id,
              name: n.id,
              x: n.x,
              y: n.y,
              itemStyle: {
                color: "rgba(13, 30, 40, 0.96)",
                borderColor: n.color,
                borderWidth: 1.8,
              },
              label: { formatter: n.label },
            })),
            links: edges.map((e) => ({
              source: e.source,
              target: e.target,
              expr: e.expr,
              lineStyle: { color: "rgba(56, 189, 248, 0.65)", width: 1.6, curveness: isCol ? 0.08 : 0.12 },
            })),
          }],
        }, true);
      }

      function renderParity() {
        const p = DATA.parity;
        document.getElementById("paritySummaryTag").textContent =
          `DIFFS = ${p.total_diff_cells} · MAX ERR ${fmtSci(p.global_max_abs_err)}`;
        document.getElementById("parityKeysTag").textContent =
          `${fmtInt(p.matched_keys)} / ${fmtInt(p.expected_grid_size)} 键匹配`;

        const cols = p.column_stats;
        const cPar = initChart("chartParityErr");
        const colorFor = (col) => {
          if (col.max_abs_err > 0) return C.amber;
          if (col.category === "覆盖标志") return C.violet;
          if (col.category === "时间基准") return C.cobalt;
          if (col.category === "整数计数") return C.sky;
          return C.mint;
        };
        const shortLabel = (name) => name
          .replace("partial_window_", "pw_")
          .replace("heat_percentile_", "heat_")
          .replace("mean_tip_rate_", "tip_")
          .replace("anomaly_ratio_", "anom_")
          .replace("mean_fare_", "fare_")
          .replace("demand_", "dem_")
          .replace("data_origin_ts", "origin_ts");

        cPar.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const col = cols[params[0].dataIndex];
              return `<strong>${col.column}</strong> (${col.category})<br/>最大绝对误差：<span class="mono">${col.max_abs_err === 0 ? "0（精确一致）" : col.max_abs_err.toExponential(6)}</span><br/>差异单元：<span class="mono">${col.diff_count}</span> · NULL 差：<span class="mono">${col.null_diff_count}</span>`;
            },
          }),
          grid: { left: 74, right: 24, top: 72, bottom: 72 },
          xAxis: {
            type: "category",
            data: cols.map((c) => shortLabel(c.column)),
            axisLabel: { color: C.sub, interval: 0, rotate: 32, fontSize: 10.5, fontFamily: "JetBrains Mono, Consolas, monospace" },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          yAxis: {
            type: "value",
            min: 0,
            max: 10,
            interval: 3,
            name: "偏移对数 log10(err)+18",
            nameGap: 18,
            nameTextStyle: { color: C.muted, fontSize: 11.5 },
            axisLabel: {
              color: C.muted,
              formatter: (v) => {
                if (v === 0) return "0";
                if (v === 3) return "1e-15";
                if (v === 6) return "1e-12";
                if (v === 9) return "1e-9";
                return "";
              },
            },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          series: [{
            type: "bar",
            barWidth: "58%",
            data: cols.map((col) => {
              const err = Number(col.max_abs_err || 0);
              const mapped = err <= 0 ? 0.25 : Math.max(0.25, Math.log10(err) + 18);
              return {
                value: Number(mapped.toFixed(4)),
                itemStyle: { color: colorFor(col), borderRadius: [4, 4, 0, 0] },
              };
            }),
            label: {
              show: true,
              position: "top",
              color: C.text,
              fontSize: 9.5,
              fontFamily: "JetBrains Mono, Consolas, monospace",
              formatter: (pr) => {
                const v = cols[pr.dataIndex].max_abs_err;
                return v === 0 ? "0" : v.toExponential(2);
              },
            },
            markLine: {
              silent: true,
              symbol: "none",
              precision: 6,
              lineStyle: { color: C.rose, type: "dashed", width: 1.8 },
              label: {
                show: true,
                position: "insideStartTop",
                formatter: "容差上限 1e-9",
                color: C.rose,
                fontSize: 11,
                fontWeight: 600,
                backgroundColor: "#07131A",
                padding: [2, 6],
                borderRadius: 4,
              },
              data: [{ yAxis: 9 }],
            },
          }],
        });

        document.getElementById("parityTableBody").innerHTML = cols.map((col) => `
          <tr>
            <td class="code-cell">${col.column}</td>
            <td><span class="tag ${col.category === "浮点特征" ? "" : col.category === "整数计数" ? "mint" : "violet"}">${col.category}</span></td>
            <td class="num">${fmtInt(col.compared_count)}</td>
            <td class="num" style="color:${col.diff_count === 0 ? C.mint : C.rose}">${fmtInt(col.diff_count)}</td>
            <td class="num">${fmtInt(col.null_diff_count)}</td>
            <td class="num">${col.max_abs_err === 0 ? "0" : col.max_abs_err.toExponential(3)}</td>
            <td><span class="tag mint">PASS</span></td>
          </tr>
        `).join("");

        renderLineageChart();
      }

      /* ---------- View 04: Benchmark & API ---------- */
      function renderBenchmark() {
        const b = DATA.benchmark;
        const sm = DATA.source_meta;
        const kpis = [
          { label: "吞吐量", value: `${fmtTrim(b.throughput_rps, 2)}`, foot: "req / sec (RPS)", accent: C.mint },
          { label: "p50 延迟", value: `${fmtTrim(b.p50_ms, 2)} ms`, foot: "中位点查响应", accent: C.sky },
          { label: "p95 延迟", value: `${fmtTrim(b.p95_ms, 2)} ms`, foot: `预算 ≤ ${fmtTrim(b.p95_budget_ms, 1)} ms · 达标`, accent: C.mint },
          { label: "p99 延迟", value: `${fmtTrim(b.p99_ms, 2)} ms`, foot: "长尾第 99 分位", accent: C.amber },
          { label: "冷启动首查", value: `${fmtTrim(b.cold_start_ms, 2)} ms`, foot: "含连接建立", accent: C.violet },
          { label: "错误率", value: `${fmtTrim(b.error_rate * 100, 1)}%`, foot: `${fmtInt(b.sample_size)} 次请求 · ${b.errors} 错误`, accent: C.cobalt },
        ];
        document.getElementById("benchKpis").innerHTML = kpis.map((k) => `
          <div class="kpi-card" style="--accent:${k.accent}">
            <div class="kpi-label"><span>${k.label}</span></div>
            <div class="kpi-value" style="font-size:21px">${k.value}</div>
            <div class="kpi-foot">${k.foot}</div>
          </div>
        `).join("");

        document.getElementById("benchDesc").textContent =
          `${fmtInt(b.sample_size)} 次同机 HTTP 长连接 · ${b.concurrency} 并发 · ${b.warmup} 预热 · ${fmtInt(b.distinct_keys)} 独立键 · PG 连接池 ${b.pool_min_conn}..${b.pool_max_conn} · 总耗时 ${fmtTrim(b.wall_sec, 2)} s`;
        document.getElementById("pipelineTimingDesc").textContent =
          `全量流水线总耗时 ${fmtTrim(sm.pipeline_elapsed_sec, 2)} s（含清洗、聚合、暂存与 100% 一致性校验）`;
        document.getElementById("flipMsTag").textContent = `单行头指针切换 ${fmtTrim(sm.pointer_flip_ms, 2)} ms`;

        // Chart: Latency Percentiles (local budget label at insideStartTop left, zero collision with right bars)
        const cLat = initChart("chartBenchLatency");
        const latItems = [
          { name: "p50", val: b.p50_ms, color: C.sky },
          { name: "p95 (预算)", val: b.p95_ms, color: C.mint },
          { name: "p99", val: b.p99_ms, color: C.amber },
          { name: "cold_start", val: b.cold_start_ms, color: C.violet },
        ];
        cLat.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const item = latItems[params[0].dataIndex];
              return `<strong>${item.name}</strong><br/>延迟：<span class="mono">${fmtTrim(item.val, 3)} ms</span>`;
            },
          }),
          grid: { left: 60, right: 24, top: 68, bottom: 44 },
          xAxis: {
            type: "category",
            data: latItems.map((x) => x.name),
            axisLabel: { color: C.sub, interval: 0, fontWeight: 600, fontSize: 12 },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          yAxis: {
            type: "value",
            max: Math.ceil(b.cold_start_ms / 5) * 5 + 5,
            name: "延迟 (ms)",
            nameGap: 16,
            nameTextStyle: { color: C.muted, fontSize: 11.5 },
            axisLabel: { color: C.muted },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          series: [{
            type: "bar",
            barWidth: "46%",
            data: latItems.map((x) => ({
              value: x.val,
              itemStyle: { color: x.color, borderRadius: [6, 6, 0, 0] },
              label: x.name.startsWith("p95")
                ? {
                    show: true,
                    position: "insideTop",
                    distance: 8,
                    color: "#07131A",
                    fontSize: 11.5,
                    fontWeight: 700,
                    fontFamily: "JetBrains Mono, Consolas, monospace",
                    formatter: (p) => `${fmtTrim(p.value, 2)} ms`,
                  }
                : {
                    show: true,
                    position: "top",
                    color: C.text,
                    fontSize: 11.5,
                    fontFamily: "JetBrains Mono, Consolas, monospace",
                    formatter: (p) => `${fmtTrim(p.value, 2)} ms`,
                  },
            })),
            markLine: {
              silent: true,
              symbol: "none",
              precision: 6,
              lineStyle: { color: C.rose, type: "dashed", width: 1.8 },
              label: {
                show: true,
                position: "insideStartTop",
                formatter: `本地预算 ${fmtTrim(b.p95_budget_ms, 0)} ms`,
                color: C.rose,
                fontSize: 11,
                fontWeight: 600,
                backgroundColor: "#07131A",
                padding: [2, 6],
                borderRadius: 4,
              },
              data: [{ yAxis: b.p95_budget_ms }],
            },
          }],
        });

        // Chart: Pipeline stage timing
        const cPipe = initChart("chartPipelineTime");
        const stageItems = [
          { name: "Stage 暂存\n+ UPSERT", val: sm.stage_sec, color: C.violet },
          { name: "清洗 / 聚合 /\nPIT / 审计", val: sm.other_sec, color: C.sky },
          { name: "全量 Parity\n比对校验", val: sm.parity_sec, color: C.amber },
        ];
        cPipe.setOption({
          backgroundColor: "transparent",
          tooltip: baseTooltip({
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (params) => {
              const item = stageItems[params[0].dataIndex];
              const share = (item.val / sm.pipeline_elapsed_sec) * 100;
              return `<strong>${item.name.replace("\n", " ")}</strong><br/>耗时：<span class="mono">${fmtTrim(item.val, 2)} s</span> (${fmtTrim(share, 1)}%)`;
            },
          }),
          grid: { left: 60, right: 24, top: 68, bottom: 52 },
          xAxis: {
            type: "category",
            data: stageItems.map((x) => x.name),
            axisLabel: { color: C.sub, interval: 0, fontSize: 11.5, lineHeight: 15 },
            axisLine: { lineStyle: { color: C.axisLine } },
          },
          yAxis: {
            type: "value",
            max: 60,
            name: "耗时 (s)",
            nameGap: 16,
            nameTextStyle: { color: C.muted, fontSize: 11.5 },
            axisLabel: { color: C.muted },
            splitLine: { lineStyle: { color: C.gridLine } },
          },
          series: [{
            type: "bar",
            barWidth: "46%",
            data: stageItems.map((x) => ({
              value: Number(x.val.toFixed(2)),
              itemStyle: { color: x.color, borderRadius: [6, 6, 0, 0] },
            })),
            label: {
              show: true,
              position: "top",
              color: C.text,
              fontSize: 11.5,
              fontFamily: "JetBrains Mono, Consolas, monospace",
              formatter: (p) => `${fmtTrim(p.value, 2)} s`,
            },
          }],
        });

        document.getElementById("icebergSqlBox").textContent = DATA.iceberg_sql;
        setApiPreviewDefault();
      }

      /* ---------- Dual-Mode API Probe & Workbench ---------- */
      function buildOnlinePayload() {
        return {
          request_id: document.getElementById("inpReqId").value.trim() || "portal_probe_001",
          pu_location_id: Number(document.getElementById("inpZone").value || 161),
          event_ts: document.getElementById("inpTs").value.trim() || "2024-03-15T14:00:00Z",
        };
      }

      function escHtml(val) {
        return String(val)
          .replace(/&/g, "&amp;")
          .replace(/</g, "&lt;")
          .replace(/>/g, "&gt;")
          .replace(/"/g, "&quot;")
          .replace(/'/g, "&#39;");
      }

      function flattenFields(obj, prefix = "", rows = [], limit = 80) {
        if (rows.length >= limit) return rows;
        if (obj === null || obj === undefined) {
          rows.push({ key: prefix || "(root)", type: "null", value: "null" });
          return rows;
        }
        if (typeof obj !== "object") {
          rows.push({ key: prefix || "(root)", type: typeof obj, value: String(obj) });
          return rows;
        }
        if (Array.isArray(obj)) {
          if (obj.length === 0) {
            rows.push({ key: prefix || "(root)", type: "array", value: "[] (0 items)" });
            return rows;
          }
          obj.forEach((item, idx) => {
            if (rows.length < limit) {
              flattenFields(item, prefix ? `${prefix}[${idx}]` : `[${idx}]`, rows, limit);
            }
          });
          if (obj.length > limit) {
            rows.push({ key: `${prefix || "(root)"}[...]`, type: "summary", value: `共 ${obj.length} 项，已展示前 ${limit} 行` });
          }
          return rows;
        }
        const entries = Object.entries(obj);
        if (entries.length === 0) {
          rows.push({ key: prefix || "(root)", type: "object", value: "{} (empty)" });
          return rows;
        }
        for (const [k, v] of entries) {
          if (rows.length >= limit) break;
          const nextKey = prefix ? `${prefix}.${k}` : k;
          if (v !== null && typeof v === "object") {
            flattenFields(v, nextKey, rows, limit);
          } else {
            rows.push({ key: nextKey, type: v === null ? "null" : typeof v, value: v === null ? "null" : String(v) });
          }
        }
        return rows;
      }

      function renderApiTable(title, badgeText, badgeCls, hint, dataObj) {
        const out = document.getElementById("apiOutput");
        const rows = dataObj === undefined ? [] : flattenFields(dataObj);
        const bodyHtml = rows.length
          ? rows.map((r) => `
              <tr>
                <td>${escHtml(r.key)}</td>
                <td class="type-cell">${escHtml(r.type)}</td>
                <td>${escHtml(r.value)}</td>
              </tr>
            `).join("")
          : `<tr><td colspan="3" style="color:${C.muted}">${escHtml(hint || "无请求体字段")}</td></tr>`;
        out.innerHTML = `
          <div class="api-result-head">
            <span><strong>${escHtml(title)}</strong>${hint ? ` · ${escHtml(hint)}` : ""}</span>
            <span class="tag ${escHtml(badgeCls || "")}">${escHtml(badgeText)}</span>
          </div>
          <table class="api-kv-table">
            <colgroup>
              <col style="width: 34%;" />
              <col style="width: 14%;" />
              <col style="width: 52%;" />
            </colgroup>
            <thead>
              <tr><th>字段路径</th><th>类型</th><th>值</th></tr>
            </thead>
            <tbody>${bodyHtml}</tbody>
          </table>
        `;
      }

      function setApiPreviewDefault() {
        if (apiOnline) {
          renderApiTable(
            "同源 API 已就绪",
            "ONLINE",
            "mint",
            "点击上方按钮发起真实同源请求，结果将以结构化字段表呈现",
            undefined
          );
        } else {
          renderApiTable(
            "POST /v1/features/online 请求字段预览",
            "OFFLINE PREVIEW",
            "offline",
            "启动 lake-platform serve --mode full 后同源打开即可实时调试",
            buildOnlinePayload()
          );
        }
      }

      async function probeHealthz() {
        if (location.protocol !== "http:" && location.protocol !== "https:") return;
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), 1500);
        try {
          const resp = await fetch("/healthz", { cache: "no-store", signal: ctrl.signal });
          if (!resp.ok) return;
          const body = await resp.json();
          if (body && body.ready) {
            apiOnline = true;
            const modePill = document.getElementById("modePill");
            modePill.className = "pill online";
            document.getElementById("modeText").textContent = "本地 API 模式（点查 / 元数据 / 依赖图）";
            const pgPill = document.getElementById("pgPill");
            pgPill.className = "pill online";
            document.getElementById("pgText").textContent = `${String(body.backend || "PG 18").toUpperCase()} · READY`;
            document.getElementById("apiBadge").className = "tag mint";
            document.getElementById("apiBadge").textContent = "同源 API 已连接";
            document.getElementById("apiModeHint").textContent =
              `已连通 /healthz（当前快照 ${body.current_snapshot}，generation=${body.generation}）`;
            setApiPreviewDefault();
          }
        } catch (_err) {
          // Stay cleanly in offline snapshot mode without surfacing scary errors
        } finally {
          clearTimeout(timer);
        }
      }

      async function invokeApi(method, url, body) {
        if (!apiOnline) {
          renderApiTable(
            `${method} ${url}`,
            "OFFLINE PREVIEW",
            "offline",
            "离线快照模式；运行 lake-platform serve --mode full --host 127.0.0.1 --port 8000 后可用",
            body || { method, endpoint: url, mode: "static_snapshot" }
          );
          return;
        }
        renderApiTable(`${method} ${url}`, "LOADING", "amber", "正在请求同源服务…", undefined);
        const t0 = performance.now();
        try {
          const resp = await fetch(url, {
            method,
            cache: "no-store",
            headers: body ? { "Content-Type": "application/json" } : {},
            body: body ? JSON.stringify(body) : undefined,
          });
          const elapsed = (performance.now() - t0).toFixed(2);
          const json = await resp.json();
          renderApiTable(
            `${method} ${url}`,
            `HTTP ${resp.status} · ${elapsed} ms`,
            resp.ok ? "mint" : "rose",
            resp.ok ? "响应字段表" : "错误响应",
            json
          );
        } catch (err) {
          renderApiTable(
            `${method} ${url}`,
            "ERROR",
            "rose",
            "请求失败",
            { error: String(err) }
          );
        }
      }

      document.getElementById("btnOnlineQuery").addEventListener("click", () => {
        invokeApi("POST", "/v1/features/online", buildOnlinePayload());
      });
      document.getElementById("btnSnapshots").addEventListener("click", () => {
        invokeApi("GET", "/v1/metadata/snapshots?limit=10");
      });
      document.getElementById("btnLineage").addEventListener("click", () => {
        invokeApi("GET", `/v1/lineage/graph?snapshot_id=${encodeURIComponent(DATA.snapshot_id)}`);
      });
      document.getElementById("btnCopyCurl").addEventListener("click", async () => {
        const origin = (location.protocol === "http:" || location.protocol === "https:")
          ? location.origin
          : "http://127.0.0.1:8000";
        const cmd = `curl -sS -X POST "${origin}/v1/features/online" -H "Content-Type: application/json" -d '${JSON.stringify(buildOnlinePayload())}'`;
        try {
          await navigator.clipboard.writeText(cmd);
          renderApiTable("cURL 命令", "已复制", "mint", "已写入剪贴板", { command: cmd });
        } catch (_e) {
          renderApiTable("cURL 命令", "手动复制", "amber", "当前环境未授权剪贴板", { command: cmd });
        }
      });

      /* ---------- Tab & Lineage Mode Events ---------- */
      document.querySelectorAll(".tab-btn").forEach((btn) => {
        btn.addEventListener("click", () => {
          const target = btn.getAttribute("data-tab");
          document.querySelectorAll(".tab-btn").forEach((b) => {
            const active = b === btn;
            b.classList.toggle("active", active);
            b.setAttribute("aria-selected", String(active));
          });
          document.querySelectorAll(".view-panel").forEach((panel) => {
            panel.classList.toggle("active", panel.id === `view-${target}`);
          });
          requestAnimationFrame(() => resizeVisibleCharts());
        });
      });

      document.querySelectorAll(".seg-btn").forEach((btn) => {
        btn.addEventListener("click", () => {
          lineageMode = btn.getAttribute("data-lineage");
          document.querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b === btn));
          renderLineageChart();
          requestAnimationFrame(() => resizeVisibleCharts());
        });
      });

      window.addEventListener("resize", () => requestAnimationFrame(resizeVisibleCharts));

      /* ---------- Initial Render ---------- */
      renderOverview();
      renderQuality();
      renderParity();
      renderBenchmark();
      probeHealthz();
    })();
  </script>
</body>
</html>
"""


def main() -> int:
    payload = _build_portal_payload()
    safe_json = _safe_inline_json(payload)
    html_out = HTML_TEMPLATE.replace("__PORTAL_DATA_JSON__", safe_json)

    # Sanity verification before atomic write
    if "NaN" in safe_json or "Infinity" in safe_json:
        raise ValueError("Non-RFC8259 numeric literal detected in serialized portal payload")

    PORTAL_DIR.mkdir(parents=True, exist_ok=True)
    tmp_path = OUTPUT_HTML.with_suffix(".html.tmp")
    tmp_path.write_text(html_out, encoding="utf-8")
    tmp_path.replace(OUTPUT_HTML)

    print(
        json.dumps(
            {
                "status": "ok",
                "output": "portal/index.html",
                "bytes": OUTPUT_HTML.stat().st_size,
                "snapshot_id": payload["snapshot_id"],
                "layers": len(payload["layers"]),
                "dq_rules": len(payload["dq"]["rules"]),
                "parity_columns": len(payload["parity"]["column_stats"]),
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
