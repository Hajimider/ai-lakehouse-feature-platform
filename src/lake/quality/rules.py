"""8 Data Quality Gate Contracts (DQ01-DQ08) with exact boundary and schema checks."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from lake.contracts import (
    APPROVED_OPTIONAL_COLUMNS,
    DEFAULT_DQ_THRESHOLDS,
    PSI_BUCKETS,
    QUARTER_END_UTC,
    QUARTER_START_UTC,
    REQUIRED_SOURCE_COLUMNS,
    ZONE_MAX,
    ZONE_MIN,
    DQThresholds,
)
from lake.ingest.source import DiscoveryReport
from lake.quality.baseline import QualityBaseline
from lake.time_utils import build_ny_dst_case_sql, format_utc_iso


@dataclass
class DQRuleResult:
    rule_id: str
    passed: bool
    status: str  # "passed" | "failed" | "not_computable"
    measured_value: float | None
    threshold: float | None
    comparator: str
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DQReport:
    rule_version: str
    passed: bool
    total_rows: int
    coverage_days: float
    baseline_source: str
    rules: list[DQRuleResult]
    candidate_baseline_snapshot: dict[str, Any] | None = None
    unparseable_files: list[dict[str, str]] = field(default_factory=list)

    @property
    def passed_count(self) -> int:
        return sum(1 for r in self.rules if r.passed)

    @property
    def failed_rules(self) -> list[str]:
        return [r.rule_id for r in self.rules if not r.passed]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "passed": self.passed,
            "passed_count": self.passed_count,
            "total_rules": len(self.rules),
            "failed_rules": self.failed_rules,
            "total_rows": self.total_rows,
            "coverage_days": self.coverage_days,
            "baseline_source": self.baseline_source,
            "unparseable_files": self.unparseable_files,
            "rules": [r.to_dict() for r in self.rules],
        }


def _type_matches_family(arrow_type: str, allowed_families: tuple[str, ...]) -> bool:
    lower = arrow_type.lower()
    for fam in allowed_families:
        if lower == fam or lower.startswith(f"{fam}[") or lower.startswith(f"{fam}(") or lower.startswith(fam):
            return True
    return False


def evaluate_schema_dq05(discovery: DiscoveryReport) -> DQRuleResult:
    """DQ05: Verify required columns, lossless logical types, timezone semantics, and approved extras."""
    if discovery.parse_errors:
        return DQRuleResult(
            rule_id="DQ05",
            passed=False,
            status="failed",
            measured_value=float(len(discovery.parse_errors)),
            threshold=0.0,
            comparator="==",
            evidence={
                "unparseable_files": discovery.parse_errors,
                "missing_columns": [],
                "unexpected_columns": [],
                "type_mismatches": [],
            },
        )

    if not discovery.files:
        return DQRuleResult(
            rule_id="DQ05",
            passed=False,
            status="failed",
            measured_value=1.0,
            threshold=0.0,
            comparator="==",
            evidence={"reason": "no_source_files"},
        )

    missing_cols: set[str] = set()
    unexpected_cols: set[str] = set()
    type_mismatches: list[dict[str, str]] = []

    for f in discovery.files:
        col_map = {c["name"]: c for c in f.columns}
        for req_name, allowed in REQUIRED_SOURCE_COLUMNS.items():
            if req_name not in col_map:
                missing_cols.add(req_name)
            else:
                atype = col_map[req_name]["arrow_type"]
                if not _type_matches_family(atype, allowed):
                    type_mismatches.append(
                        {
                            "file": f.relative_path,
                            "column": req_name,
                            "actual_type": atype,
                            "allowed": ",".join(allowed),
                        }
                    )
        for col_name, cinfo in col_map.items():
            if col_name in REQUIRED_SOURCE_COLUMNS:
                continue
            if col_name in APPROVED_OPTIONAL_COLUMNS:
                allowed = APPROVED_OPTIONAL_COLUMNS[col_name]
                if not _type_matches_family(cinfo["arrow_type"], allowed):
                    type_mismatches.append(
                        {
                            "file": f.relative_path,
                            "column": col_name,
                            "actual_type": cinfo["arrow_type"],
                            "allowed": ",".join(allowed),
                        }
                    )
            else:
                unexpected_cols.add(col_name)

    diff_count = len(missing_cols) + len(unexpected_cols) + len(type_mismatches)
    passed = diff_count == 0
    return DQRuleResult(
        rule_id="DQ05",
        passed=passed,
        status="passed" if passed else "failed",
        measured_value=float(diff_count),
        threshold=0.0,
        comparator="==",
        evidence={
            "missing_columns": sorted(missing_cols),
            "unexpected_columns": sorted(unexpected_cols),
            "type_mismatches": type_mismatches,
        },
    )


def compute_psi_266(
    baseline_counts: dict[int, float],
    candidate_counts: dict[int, float],
    smoothing: float = 0.5,
) -> tuple[float, list[dict[str, Any]]]:
    """Compute 266-bucket Zone PSI with +0.5 Laplace smoothing on both distributions.

    Buckets: 0 (unknown/null/out-of-domain) and 1..265.
    Formula: sum((p_i - q_i) * ln(p_i / q_i)) where p = candidate, q = baseline.
    """
    cand_raw = [float(candidate_counts.get(b, 0.0)) + smoothing for b in range(PSI_BUCKETS)]
    base_raw = [float(baseline_counts.get(b, 0.0)) + smoothing for b in range(PSI_BUCKETS)]
    cand_tot = sum(cand_raw)
    base_tot = sum(base_raw)

    psi = 0.0
    contributions: list[dict[str, Any]] = []
    for b in range(PSI_BUCKETS):
        p = cand_raw[b] / cand_tot
        q = base_raw[b] / base_tot
        contrib = (p - q) * math.log(p / q)
        psi += contrib
        contributions.append(
            {
                "bucket": b,
                "candidate_prob": round(p, 8),
                "baseline_prob": round(q, 8),
                "contribution": round(contrib, 8),
            }
        )
    contributions.sort(key=lambda x: x["contribution"], reverse=True)
    return float(psi), contributions[:10]


def _sql_quote(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"


def evaluate_dq_on_bronze(
    con: duckdb.DuckDBPyConnection,
    bronze_glob: Path | None,
    discovery: DiscoveryReport,
    baseline: QualityBaseline,
    thresholds: DQThresholds = DEFAULT_DQ_THRESHOLDS,
    quarter_start_utc: datetime = QUARTER_START_UTC,
    quarter_end_utc: datetime = QUARTER_END_UTC,
    coverage_days_override: float | None = None,
    wall_clock_tz: str = "America/New_York",
) -> DQReport:
    """Evaluate all 8 DQ contracts on the pre-quarantine candidate Bronze batch."""
    dq05 = evaluate_schema_dq05(discovery)

    # If schema is unparseable or required columns are missing, mark column-dependent rules not_computable
    schema_blocks_computation = bool(discovery.parse_errors) or bool(
        dq05.evidence.get("missing_columns")
    )
    if schema_blocks_computation or bronze_glob is None:
        rules: list[DQRuleResult] = []
        for rid in ("DQ01", "DQ02", "DQ03", "DQ04", "DQ05", "DQ06", "DQ07", "DQ08"):
            if rid == "DQ05":
                rules.append(dq05)
            else:
                rules.append(
                    DQRuleResult(
                        rule_id=rid,
                        passed=False,
                        status="not_computable",
                        measured_value=None,
                        threshold=None,
                        comparator="n/a",
                        evidence={"reason": "blocked_by_schema_or_unparseable_input"},
                    )
                )
        return DQReport(
            rule_version=thresholds.rule_version,
            passed=False,
            total_rows=0,
            coverage_days=0.0,
            baseline_source=baseline.source,
            rules=rules,
            unparseable_files=discovery.parse_errors,
        )

    con.execute("SET TimeZone='UTC'")
    bronze_expr = _sql_quote(bronze_glob)
    q_start_iso = format_utc_iso(quarter_start_utc)
    q_end_iso = format_utc_iso(quarter_end_utc)

    if wall_clock_tz == "America/New_York":
        _, pu_utc_sql = build_ny_dst_case_sql("CAST(tpep_pickup_datetime AS TIMESTAMP)")
        _, do_utc_sql = build_ny_dst_case_sql("CAST(tpep_dropoff_datetime AS TIMESTAMP)")
    else:
        pu_utc_sql = "CAST(tpep_pickup_datetime AS TIMESTAMPTZ)"
        do_utc_sql = "CAST(tpep_dropoff_datetime AS TIMESTAMPTZ)"

    agg = con.execute(
        f"""
        WITH norm AS (
            SELECT
                PULocationID,
                tpep_pickup_datetime,
                tpep_dropoff_datetime,
                {pu_utc_sql} AS pu_utc,
                {do_utc_sql} AS do_utc,
                CAST(fare_amount AS DOUBLE) AS fare_amount
            FROM read_parquet({bronze_expr})
        )
        SELECT
            COUNT(*)::BIGINT AS total_rows,
            COUNT(*) FILTER (WHERE PULocationID IS NULL)::BIGINT AS null_pu,
            COUNT(*) FILTER (WHERE tpep_pickup_datetime IS NULL)::BIGINT AS null_pickup_ts,
            COUNT(*) FILTER (WHERE tpep_dropoff_datetime IS NULL)::BIGINT AS null_dropoff_ts,
            COUNT(*) FILTER (WHERE PULocationID IS NULL OR tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL)::BIGINT AS null_union,
            COUNT(*) FILTER (WHERE fare_amount IS NOT NULL AND NOT isnan(fare_amount) AND fare_amount < 0)::BIGINT AS neg_fare_cnt,
            MIN(CASE WHEN fare_amount IS NOT NULL AND NOT isnan(fare_amount) THEN fare_amount ELSE NULL END) AS min_fare,
            COUNT(*) FILTER (WHERE pu_utc IS NOT NULL AND do_utc IS NOT NULL AND (epoch(do_utc) - epoch(pu_utc)) > 86400)::BIGINT AS over_24h_cnt,
            MAX(CASE WHEN pu_utc IS NOT NULL AND do_utc IS NOT NULL THEN (epoch(do_utc) - epoch(pu_utc)) ELSE NULL END) AS max_dur_sec,
            COUNT(*) FILTER (WHERE pu_utc IS NOT NULL AND (pu_utc < TIMESTAMPTZ '{q_start_iso}' OR pu_utc >= TIMESTAMPTZ '{q_end_iso}'))::BIGINT AS oob_cnt,
            MIN(pu_utc) AS min_pu_utc,
            MAX(pu_utc) AS max_pu_utc,
            COUNT(DISTINCT CAST(pu_utc AS DATE)) FILTER (WHERE pu_utc >= TIMESTAMPTZ '{q_start_iso}' AND pu_utc < TIMESTAMPTZ '{q_end_iso}')::BIGINT AS active_days
        FROM norm
        """
    ).fetchone()
    assert agg is not None

    total_rows = int(agg[0])
    if total_rows == 0:
        empty_rules = [
            DQRuleResult(
                rule_id=rid,
                passed=False if rid != "DQ05" else dq05.passed,
                status="failed" if rid != "DQ05" else dq05.status,
                measured_value=None if rid != "DQ05" else dq05.measured_value,
                threshold=None if rid != "DQ05" else dq05.threshold,
                comparator="n/a" if rid != "DQ05" else dq05.comparator,
                evidence={"reason": "empty_batch"} if rid != "DQ05" else dq05.evidence,
            )
            for rid in ("DQ01", "DQ02", "DQ03", "DQ04", "DQ05", "DQ06", "DQ07", "DQ08")
        ]
        return DQReport(
            rule_version=thresholds.rule_version,
            passed=False,
            total_rows=0,
            coverage_days=0.0,
            baseline_source=baseline.source,
            rules=empty_rules,
            unparseable_files=discovery.parse_errors,
        )

    null_pu, null_pickup_ts, null_dropoff_ts, null_union = int(agg[1]), int(agg[2]), int(agg[3]), int(agg[4])
    neg_fare_cnt = int(agg[5])
    min_fare = float(agg[6]) if agg[6] is not None else None
    over_24h_cnt = int(agg[7])
    max_dur_sec = float(agg[8]) if agg[8] is not None else None
    oob_cnt = int(agg[9])
    min_pu_utc = format_utc_iso(agg[10]) if agg[10] is not None else None
    max_pu_utc = format_utc_iso(agg[11]) if agg[11] is not None else None
    active_days = max(1, int(agg[12]))

    # Coverage days: full Q1 has 91 days (Jan 31 + Feb 29 + Mar 31); for partial batches use active calendar days
    if coverage_days_override is not None:
        coverage_days = float(coverage_days_override)
    else:
        coverage_days = 91.0 if active_days >= 88 else float(active_days)

    # Zone histogram (266 buckets)
    zone_rows = con.execute(
        f"""
        SELECT
            CASE WHEN PULocationID BETWEEN {ZONE_MIN} AND {ZONE_MAX} THEN CAST(PULocationID AS INTEGER) ELSE 0 END AS bucket,
            COUNT(*)::BIGINT AS cnt
        FROM read_parquet({bronze_expr})
        GROUP BY 1
        """
    ).fetchall()
    cand_zone_counts: dict[int, float] = {b: 0.0 for b in range(PSI_BUCKETS)}
    for b, c in zone_rows:
        cand_zone_counts[int(b)] = float(c)

    # Top 10 valid zones share (denominator = total_rows)
    valid_zone_counts = sorted(
        [(z, int(cand_zone_counts[z])) for z in range(ZONE_MIN, ZONE_MAX + 1) if cand_zone_counts[z] > 0],
        key=lambda x: (-x[1], x[0]),
    )
    top10 = valid_zone_counts[:10]
    top10_sum = sum(c for _, c in top10)
    top10_share = top10_sum / total_rows

    # Compute individual rules (exact boundary equality passes!)
    null_rate = null_union / total_rows
    dq01 = DQRuleResult(
        rule_id="DQ01",
        passed=null_rate <= thresholds.dq01_null_key_max,
        status="passed" if null_rate <= thresholds.dq01_null_key_max else "failed",
        measured_value=null_rate,
        threshold=thresholds.dq01_null_key_max,
        comparator="<=",
        evidence={
            "null_pu_location_id": null_pu,
            "null_pickup_ts": null_pickup_ts,
            "null_dropoff_ts": null_dropoff_ts,
            "null_union": null_union,
            "total_rows": total_rows,
        },
    )

    neg_rate = neg_fare_cnt / total_rows
    dq02 = DQRuleResult(
        rule_id="DQ02",
        passed=neg_rate <= thresholds.dq02_neg_fare_max,
        status="passed" if neg_rate <= thresholds.dq02_neg_fare_max else "failed",
        measured_value=neg_rate,
        threshold=thresholds.dq02_neg_fare_max,
        comparator="<=",
        evidence={
            "negative_fare_rows": neg_fare_cnt,
            "min_fare_amount": min_fare,
            "total_rows": total_rows,
        },
    )

    over24_rate = over_24h_cnt / total_rows
    dq03 = DQRuleResult(
        rule_id="DQ03",
        passed=over24_rate <= thresholds.dq03_over_24h_max,
        status="passed" if over24_rate <= thresholds.dq03_over_24h_max else "failed",
        measured_value=over24_rate,
        threshold=thresholds.dq03_over_24h_max,
        comparator="<=",
        evidence={
            "over_24h_rows": over_24h_cnt,
            "max_duration_sec": max_dur_sec,
            "total_rows": total_rows,
        },
    )

    cand_daily_avg = total_rows / coverage_days
    daily_ratio = cand_daily_avg / baseline.daily_avg_rows if baseline.daily_avg_rows > 0 else 0.0
    dq04 = DQRuleResult(
        rule_id="DQ04",
        passed=daily_ratio >= thresholds.dq04_daily_avg_min_ratio,
        status="passed" if daily_ratio >= thresholds.dq04_daily_avg_min_ratio else "failed",
        measured_value=daily_ratio,
        threshold=thresholds.dq04_daily_avg_min_ratio,
        comparator=">=",
        evidence={
            "candidate_rows": total_rows,
            "candidate_coverage_days": coverage_days,
            "candidate_daily_avg": round(cand_daily_avg, 4),
            "baseline_rows": baseline.total_rows,
            "baseline_coverage_days": baseline.coverage_days,
            "baseline_daily_avg": round(baseline.daily_avg_rows, 4),
        },
    )

    psi_val, psi_top = compute_psi_266(baseline.zone_counts, cand_zone_counts)
    dq06 = DQRuleResult(
        rule_id="DQ06",
        passed=psi_val <= thresholds.dq06_zone_psi_max,
        status="passed" if psi_val <= thresholds.dq06_zone_psi_max else "failed",
        measured_value=psi_val,
        threshold=thresholds.dq06_zone_psi_max,
        comparator="<=",
        evidence={
            "psi": round(psi_val, 8),
            "buckets": PSI_BUCKETS,
            "smoothing": 0.5,
            "top_drift_buckets": psi_top,
        },
    )

    dq07 = DQRuleResult(
        rule_id="DQ07",
        passed=top10_share <= thresholds.dq07_top10_share_max,
        status="passed" if top10_share <= thresholds.dq07_top10_share_max else "failed",
        measured_value=top10_share,
        threshold=thresholds.dq07_top10_share_max,
        comparator="<=",
        evidence={
            "top10_rows": top10_sum,
            "total_rows": total_rows,
            "top10_zones": [{"pu_location_id": z, "count": c} for z, c in top10],
        },
    )

    oob_rate = oob_cnt / total_rows
    dq08 = DQRuleResult(
        rule_id="DQ08",
        passed=oob_rate <= thresholds.dq08_oob_quarter_max,
        status="passed" if oob_rate <= thresholds.dq08_oob_quarter_max else "failed",
        measured_value=oob_rate,
        threshold=thresholds.dq08_oob_quarter_max,
        comparator="<=",
        evidence={
            "oob_rows": oob_cnt,
            "total_rows": total_rows,
            "min_pickup_ts_utc": min_pu_utc,
            "max_pickup_ts_utc": max_pu_utc,
            "quarter_start_utc": q_start_iso,
            "quarter_end_utc": q_end_iso,
        },
    )

    rules = [dq01, dq02, dq03, dq04, dq05, dq06, dq07, dq08]
    overall_passed = all(r.passed for r in rules)

    cand_baseline = QualityBaseline(
        mode=discovery.mode,
        source="previous_snapshot",
        coverage_days=coverage_days,
        total_rows=total_rows,
        daily_avg_rows=cand_daily_avg,
        zone_counts=cand_zone_counts,
    ).to_dict()

    return DQReport(
        rule_version=thresholds.rule_version,
        passed=overall_passed,
        total_rows=total_rows,
        coverage_days=coverage_days,
        baseline_source=baseline.source,
        rules=rules,
        candidate_baseline_snapshot=cand_baseline,
        unparseable_files=discovery.parse_errors,
    )
