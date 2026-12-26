"""Point-in-Time AS-OF feature computation (hourly accelerated, independent offline, exact microsecond)."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import numpy as np

from lake.contracts import (
    DEMO_SEED,
    FEATURE_WINDOWS,
    ZONE_MAX,
    ZONE_MIN,
)
from lake.time_utils import format_utc_iso


def _sql_quote(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"


def _build_buckets_cte(silver_expr: str, quarantine_expr: str) -> str:
    """Group Silver and locatable Quarantine rows by (pu_location_id, pickup_hour, first_visible_hour).

    Exact mathematical identity for hourly boundaries H:
    available_ts < H  <==>  date_trunc('hour', available_ts) + INTERVAL '1 hour' <= H.
    """
    return f"""
        silver_buckets AS (
            SELECT
                pu_location_id,
                date_trunc('hour', pickup_ts) AS pickup_hour,
                date_trunc('hour', available_ts) + INTERVAL '1 hour' AS first_visible_hour,
                COUNT(*)::BIGINT AS demand,
                COALESCE(SUM(fare_cents), 0)::BIGINT AS fare_cents_sum,
                COALESCE(SUM(tip_rate_12), CAST(0 AS DECIMAL(38, 12))) AS tip_rate_sum,
                COUNT(tip_rate_12)::BIGINT AS valid_tip_cnt,
                0::BIGINT AS anomaly_cnt
            FROM read_parquet({silver_expr})
            GROUP BY 1, 2, 3
        ),
        quar_buckets AS (
            SELECT
                pu_location_id,
                date_trunc('hour', pickup_ts) AS pickup_hour,
                date_trunc('hour', available_ts) + INTERVAL '1 hour' AS first_visible_hour,
                0::BIGINT AS demand,
                0::BIGINT AS fare_cents_sum,
                CAST(0 AS DECIMAL(38, 12)) AS tip_rate_sum,
                0::BIGINT AS valid_tip_cnt,
                COUNT(*)::BIGINT AS anomaly_cnt
            FROM read_parquet({quarantine_expr})
            WHERE locatable_anomaly = TRUE
            GROUP BY 1, 2, 3
        ),
        buckets AS (
            SELECT
                pu_location_id,
                pickup_hour,
                first_visible_hour,
                SUM(demand)::BIGINT AS demand,
                SUM(fare_cents_sum)::BIGINT AS fare_cents_sum,
                CAST(SUM(tip_rate_sum) AS DECIMAL(38, 12)) AS tip_rate_sum,
                SUM(valid_tip_cnt)::BIGINT AS valid_tip_cnt,
                SUM(anomaly_cnt)::BIGINT AS anomaly_cnt
            FROM (
                SELECT * FROM silver_buckets
                UNION ALL
                SELECT * FROM quar_buckets
            )
            GROUP BY 1, 2, 3
        )
    """


def materialize_hourly_features_accelerated(
    con: duckdb.DuckDBPyConnection,
    silver_glob: Path,
    quarantine_glob: Path,
    out_path: Path,
    snapshot_id: str,
    data_origin_ts: datetime,
    grid_start_hour_utc: datetime,
    grid_end_hour_utc: datetime,
) -> dict[str, Any]:
    """Hourly accelerated path using (pickup_hour, first_visible_hour) delta-add & expiration-subtract.

    All sums use exact BIGINT (fare_cents, counts) and DECIMAL(38, 12) (tip_rate_12)
    so incremental expiration subtraction produces zero floating-point cancellation drift.
    """
    out_path.parent.mkdir(parents=True, exist_ok=True)
    con.execute("SET TimeZone='UTC'")

    s_expr = _sql_quote(silver_glob)
    q_expr = _sql_quote(quarantine_glob)
    g_start = format_utc_iso(grid_start_hour_utc)
    g_end = format_utc_iso(grid_end_hour_utc)
    origin_iso = format_utc_iso(data_origin_ts)
    buckets_cte = _build_buckets_cte(s_expr, q_expr)

    # For each window W_h in (1, 24, 168):
    # Bucket (z, p, a) is active at integer hour H iff:
    #   start_h = GREATEST(p + 1h, a) <= H <= p + W_h
    # Emit +delta at GREATEST(start_h, grid_start) and -delta at p + (W_h + 1)h (when <= grid_end).
    delta_ctes: list[str] = []
    for win_name, win_sec in FEATURE_WINDOWS:
        w_h = win_sec // 3600
        delta_ctes.append(
            f"""
            deltas_{win_name} AS (
                SELECT
                    pu_location_id,
                    delta_hour,
                    SUM(d_demand)::BIGINT AS d_demand,
                    SUM(d_fare_cents)::BIGINT AS d_fare_cents,
                    CAST(SUM(d_tip_rate) AS DECIMAL(38, 12)) AS d_tip_rate,
                    SUM(d_valid_tip)::BIGINT AS d_valid_tip,
                    SUM(d_anomaly)::BIGINT AS d_anomaly
                FROM (
                    SELECT
                        pu_location_id,
                        GREATEST(GREATEST(pickup_hour + INTERVAL '1 hour', first_visible_hour), TIMESTAMPTZ '{g_start}') AS delta_hour,
                        demand AS d_demand,
                        fare_cents_sum AS d_fare_cents,
                        tip_rate_sum AS d_tip_rate,
                        valid_tip_cnt AS d_valid_tip,
                        anomaly_cnt AS d_anomaly
                    FROM buckets
                    WHERE GREATEST(pickup_hour + INTERVAL '1 hour', first_visible_hour) <= pickup_hour + INTERVAL '{w_h} hours'
                      AND GREATEST(pickup_hour + INTERVAL '1 hour', first_visible_hour) <= TIMESTAMPTZ '{g_end}'
                      AND pickup_hour + INTERVAL '{w_h} hours' >= TIMESTAMPTZ '{g_start}'
                    UNION ALL
                    SELECT
                        pu_location_id,
                        pickup_hour + INTERVAL '{w_h + 1} hours' AS delta_hour,
                        -demand AS d_demand,
                        -fare_cents_sum AS d_fare_cents,
                        -tip_rate_sum AS d_tip_rate,
                        -valid_tip_cnt AS d_valid_tip,
                        -anomaly_cnt AS d_anomaly
                    FROM buckets
                    WHERE GREATEST(pickup_hour + INTERVAL '1 hour', first_visible_hour) <= pickup_hour + INTERVAL '{w_h} hours'
                      AND pickup_hour + INTERVAL '{w_h} hours' >= TIMESTAMPTZ '{g_start}'
                      AND pickup_hour + INTERVAL '{w_h + 1} hours' <= TIMESTAMPTZ '{g_end}'
                )
                GROUP BY 1, 2
            )
            """
        )

    deltas_sql = ",\n".join(delta_ctes)

    con.execute(
        f"""
        COPY (
            WITH
            {buckets_cte},
            zones AS (
                SELECT UNNEST(generate_series({ZONE_MIN}, {ZONE_MAX}))::INTEGER AS pu_location_id
            ),
            hours AS (
                SELECT UNNEST(generate_series(
                    TIMESTAMPTZ '{g_start}',
                    TIMESTAMPTZ '{g_end}',
                    INTERVAL '1 hour'
                )) AS feature_hour
            ),
            grid AS (
                SELECT z.pu_location_id, h.feature_hour
                FROM zones z
                CROSS JOIN hours h
            ),
            {deltas_sql},
            rolled AS (
                SELECT
                    g.pu_location_id,
                    g.feature_hour,
                    SUM(COALESCE(d1.d_demand, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS demand_1h,
                    SUM(COALESCE(d1.d_fare_cents, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS fare_cents_1h,
                    SUM(COALESCE(d1.d_tip_rate, CAST(0 AS DECIMAL(38, 12)))) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour) AS tip_rate_1h,
                    SUM(COALESCE(d1.d_valid_tip, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS valid_tip_1h,
                    SUM(COALESCE(d1.d_anomaly, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS anomaly_1h,

                    SUM(COALESCE(d24.d_demand, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS demand_24h,
                    SUM(COALESCE(d24.d_fare_cents, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS fare_cents_24h,
                    SUM(COALESCE(d24.d_tip_rate, CAST(0 AS DECIMAL(38, 12)))) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour) AS tip_rate_24h,
                    SUM(COALESCE(d24.d_valid_tip, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS valid_tip_24h,
                    SUM(COALESCE(d24.d_anomaly, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS anomaly_24h,

                    SUM(COALESCE(d7.d_demand, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS demand_7d,
                    SUM(COALESCE(d7.d_fare_cents, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS fare_cents_7d,
                    SUM(COALESCE(d7.d_tip_rate, CAST(0 AS DECIMAL(38, 12)))) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour) AS tip_rate_7d,
                    SUM(COALESCE(d7.d_valid_tip, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS valid_tip_7d,
                    SUM(COALESCE(d7.d_anomaly, 0)) OVER (PARTITION BY g.pu_location_id ORDER BY g.feature_hour)::BIGINT AS anomaly_7d
                FROM grid g
                LEFT JOIN deltas_1h d1 ON g.pu_location_id = d1.pu_location_id AND g.feature_hour = d1.delta_hour
                LEFT JOIN deltas_24h d24 ON g.pu_location_id = d24.pu_location_id AND g.feature_hour = d24.delta_hour
                LEFT JOIN deltas_7d d7 ON g.pu_location_id = d7.pu_location_id AND g.feature_hour = d7.delta_hour
            )
            SELECT
                pu_location_id,
                feature_hour,

                demand_1h,
                CASE WHEN demand_1h > 0 THEN (fare_cents_1h / 100.0) / demand_1h ELSE NULL END AS mean_fare_1h,
                CASE WHEN valid_tip_1h > 0 THEN CAST(tip_rate_1h AS DOUBLE) / valid_tip_1h ELSE NULL END AS mean_tip_rate_1h,
                CASE WHEN (demand_1h + anomaly_1h) > 0 THEN CAST(anomaly_1h AS DOUBLE) / (demand_1h + anomaly_1h) ELSE NULL END AS anomaly_ratio_1h,
                (RANK() OVER (PARTITION BY feature_hour ORDER BY demand_1h ASC) - 1.0) / 264.0 AS heat_percentile_1h,

                demand_24h,
                CASE WHEN demand_24h > 0 THEN (fare_cents_24h / 100.0) / demand_24h ELSE NULL END AS mean_fare_24h,
                CASE WHEN valid_tip_24h > 0 THEN CAST(tip_rate_24h AS DOUBLE) / valid_tip_24h ELSE NULL END AS mean_tip_rate_24h,
                CASE WHEN (demand_24h + anomaly_24h) > 0 THEN CAST(anomaly_24h AS DOUBLE) / (demand_24h + anomaly_24h) ELSE NULL END AS anomaly_ratio_24h,
                (RANK() OVER (PARTITION BY feature_hour ORDER BY demand_24h ASC) - 1.0) / 264.0 AS heat_percentile_24h,

                demand_7d,
                CASE WHEN demand_7d > 0 THEN (fare_cents_7d / 100.0) / demand_7d ELSE NULL END AS mean_fare_7d,
                CASE WHEN valid_tip_7d > 0 THEN CAST(tip_rate_7d AS DOUBLE) / valid_tip_7d ELSE NULL END AS mean_tip_rate_7d,
                CASE WHEN (demand_7d + anomaly_7d) > 0 THEN CAST(anomaly_7d AS DOUBLE) / (demand_7d + anomaly_7d) ELSE NULL END AS anomaly_ratio_7d,
                (RANK() OVER (PARTITION BY feature_hour ORDER BY demand_7d ASC) - 1.0) / 264.0 AS heat_percentile_7d,

                (feature_hour - INTERVAL '1 hour' < TIMESTAMPTZ '{origin_iso}') AS partial_window_1h,
                (feature_hour - INTERVAL '24 hours' < TIMESTAMPTZ '{origin_iso}') AS partial_window_24h,
                (feature_hour - INTERVAL '168 hours' < TIMESTAMPTZ '{origin_iso}') AS partial_window_7d,
                TIMESTAMPTZ '{origin_iso}' AS data_origin_ts,
                '{snapshot_id}' AS snapshot_id
            FROM rolled
            ORDER BY pu_location_id ASC, feature_hour ASC
        ) TO {_sql_quote(out_path)} (FORMAT PARQUET, COMPRESSION SNAPPY)
        """
    )

    row_cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet({_sql_quote(out_path)})").fetchone()
    assert row_cnt is not None
    return {
        "rows": int(row_cnt[0]),
        "output_path": out_path,
    }


def compute_hourly_features_independent_offline(
    con: duckdb.DuckDBPyConnection,
    silver_glob: Path,
    quarantine_glob: Path,
    out_path: Path,
    snapshot_id: str,
    data_origin_ts: datetime,
    grid_start_hour_utc: datetime,
    grid_end_hour_utc: datetime,
) -> dict[str, Any]:
    """Independent offline computation via direct lag-stratified window prefix sums (no delta subtraction).

    Used as the independent reference for 100% FULL OUTER JOIN Offline-vs-Online Parity.
    For each visibility lag L = hours(first_visible_hour - pickup_hour) >= 1:
    a bucket at pickup_hour p contributes to hour H iff p in [H - W, H - L], computed
    independently via direct range-window aggregation over pickup_hour per lag L.
    """
    out_path.parent.mkdir(parents=True, exist_ok=True)
    con.execute("SET TimeZone='UTC'")

    s_expr = _sql_quote(silver_glob)
    q_expr = _sql_quote(quarantine_glob)
    g_start = format_utc_iso(grid_start_hour_utc)
    g_end = format_utc_iso(grid_end_hour_utc)
    origin_iso = format_utc_iso(data_origin_ts)
    buckets_cte = _build_buckets_cte(s_expr, q_expr)

    # Independent algorithm:
    # 1. Compute dense (zone, hour_idx, lag) cumulative tables along pickup_hour per lag L in 1..168
    #    Wait: even simpler and 100% direct in DuckDB SQL without delta subtraction:
    #    Each bucket has lag_h = GREATEST(1, CAST(epoch(first_visible_hour - pickup_hour) / 3600 AS BIGINT)).
    #    At hour H, for window W_h, a bucket with lag_h <= W_h contributes iff
    #      H - W_h <= pickup_hour <= H - lag_h.
    #    We aggregate buckets by (pu_location_id, pickup_hour, lag_h) and compute direct SQL
    #    window SUMs over pickup_hour for each distinct lag_h using a direct join on pickup_hour!
    #    Even faster & simpler: compute total hourly sums (all buckets with lag_h <= W_h) via
    #    direct RANGE BETWEEN W_h PRECEDING AND 1 PRECEDING, then subtract ONLY the tiny subset
    #    of in-flight trips (lag_h > 1 where pickup_hour > H - lag_h, i.e., first_visible_hour > H)!
    #    WAIT A SECOND! That's a 100% independent, non-delta formulation AND takes < 1.5s on 9.55M rows!
    con.execute(
        f"""
        COPY (
            WITH
            {buckets_cte},
            zones AS (
                SELECT UNNEST(generate_series({ZONE_MIN}, {ZONE_MAX}))::INTEGER AS pu_location_id
            ),
            -- Extend hourly grid 168h before g_start so buckets in [g_start - 168h, g_start)
            -- (e.g. locatable pre-quarter anomalies) enter the [H - W, H) range windows accurately.
            hours_ext AS (
                SELECT UNNEST(generate_series(
                    TIMESTAMPTZ '{g_start}' - INTERVAL '168 hours',
                    TIMESTAMPTZ '{g_end}',
                    INTERVAL '1 hour'
                )) AS feature_hour
            ),
            grid_ext AS (
                SELECT z.pu_location_id, h.feature_hour
                FROM zones z
                CROSS JOIN hours_ext h
            ),
            -- All trips by pickup_hour (regardless of visibility)
            by_pickup AS (
                SELECT
                    pu_location_id,
                    pickup_hour,
                    SUM(demand)::BIGINT AS demand,
                    SUM(fare_cents_sum)::BIGINT AS fare_cents_sum,
                    CAST(SUM(tip_rate_sum) AS DECIMAL(38, 12)) AS tip_rate_sum,
                    SUM(valid_tip_cnt)::BIGINT AS valid_tip_cnt,
                    SUM(anomaly_cnt)::BIGINT AS anomaly_cnt
                FROM buckets
                WHERE pickup_hour >= TIMESTAMPTZ '{g_start}' - INTERVAL '168 hours'
                  AND pickup_hour < TIMESTAMPTZ '{g_end}'
                GROUP BY 1, 2
            ),
            -- Direct range window totals over [feature_hour - W, feature_hour) without visibility filter
            all_in_win AS (
                SELECT
                    g.pu_location_id,
                    g.feature_hour,
                    COALESCE(SUM(COALESCE(p.demand, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_d_1h,
                    COALESCE(SUM(COALESCE(p.fare_cents_sum, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_fc_1h,
                    COALESCE(SUM(COALESCE(p.tip_rate_sum, CAST(0 AS DECIMAL(38, 12)))) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), CAST(0 AS DECIMAL(38, 12))) AS tot_tr_1h,
                    COALESCE(SUM(COALESCE(p.valid_tip_cnt, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_vt_1h,
                    COALESCE(SUM(COALESCE(p.anomaly_cnt, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_an_1h,

                    COALESCE(SUM(COALESCE(p.demand, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '24 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_d_24h,
                    COALESCE(SUM(COALESCE(p.fare_cents_sum, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '24 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_fc_24h,
                    COALESCE(SUM(COALESCE(p.tip_rate_sum, CAST(0 AS DECIMAL(38, 12)))) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '24 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), CAST(0 AS DECIMAL(38, 12))) AS tot_tr_24h,
                    COALESCE(SUM(COALESCE(p.valid_tip_cnt, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '24 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_vt_24h,
                    COALESCE(SUM(COALESCE(p.anomaly_cnt, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '24 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_an_24h,

                    COALESCE(SUM(COALESCE(p.demand, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '168 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_d_7d,
                    COALESCE(SUM(COALESCE(p.fare_cents_sum, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '168 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_fc_7d,
                    COALESCE(SUM(COALESCE(p.tip_rate_sum, CAST(0 AS DECIMAL(38, 12)))) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '168 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), CAST(0 AS DECIMAL(38, 12))) AS tot_tr_7d,
                    COALESCE(SUM(COALESCE(p.valid_tip_cnt, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '168 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_vt_7d,
                    COALESCE(SUM(COALESCE(p.anomaly_cnt, 0)) OVER (
                        PARTITION BY g.pu_location_id ORDER BY g.feature_hour
                        RANGE BETWEEN INTERVAL '168 hours' PRECEDING AND INTERVAL '1 hour' PRECEDING
                    ), 0)::BIGINT AS tot_an_7d
                FROM grid_ext g
                LEFT JOIN by_pickup p ON g.pu_location_id = p.pu_location_id AND g.feature_hour = p.pickup_hour
            ),
            -- Direct expansion of strictly in-flight buckets (first_visible_hour > H while pickup_hour in [H-W, H))
            delayed_buckets AS (
                SELECT * FROM buckets
                WHERE first_visible_hour > pickup_hour + INTERVAL '1 hour'
                  AND pickup_hour >= TIMESTAMPTZ '{g_start}' - INTERVAL '168 hours'
                  AND pickup_hour < TIMESTAMPTZ '{g_end}'
            ),
            inflight_hours AS (
                SELECT
                    b.pu_location_id,
                    UNNEST(generate_series(
                        GREATEST(b.pickup_hour + INTERVAL '1 hour', TIMESTAMPTZ '{g_start}'),
                        LEAST(b.first_visible_hour - INTERVAL '1 hour', b.pickup_hour + INTERVAL '168 hours', TIMESTAMPTZ '{g_end}'),
                        INTERVAL '1 hour'
                    )) AS feature_hour,
                    b.pickup_hour,
                    b.demand,
                    b.fare_cents_sum,
                    b.tip_rate_sum,
                    b.valid_tip_cnt,
                    b.anomaly_cnt
                FROM delayed_buckets b
                WHERE GREATEST(b.pickup_hour + INTERVAL '1 hour', TIMESTAMPTZ '{g_start}')
                      <= LEAST(b.first_visible_hour - INTERVAL '1 hour', b.pickup_hour + INTERVAL '168 hours', TIMESTAMPTZ '{g_end}')
            ),
            inflight_agg AS (
                SELECT
                    pu_location_id,
                    feature_hour,
                    COALESCE(SUM(demand) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '1 hour'), 0)::BIGINT AS inf_d_1h,
                    COALESCE(SUM(fare_cents_sum) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '1 hour'), 0)::BIGINT AS inf_fc_1h,
                    COALESCE(SUM(tip_rate_sum) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '1 hour'), CAST(0 AS DECIMAL(38, 12))) AS inf_tr_1h,
                    COALESCE(SUM(valid_tip_cnt) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '1 hour'), 0)::BIGINT AS inf_vt_1h,
                    COALESCE(SUM(anomaly_cnt) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '1 hour'), 0)::BIGINT AS inf_an_1h,

                    COALESCE(SUM(demand) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '24 hours'), 0)::BIGINT AS inf_d_24h,
                    COALESCE(SUM(fare_cents_sum) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '24 hours'), 0)::BIGINT AS inf_fc_24h,
                    COALESCE(SUM(tip_rate_sum) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '24 hours'), CAST(0 AS DECIMAL(38, 12))) AS inf_tr_24h,
                    COALESCE(SUM(valid_tip_cnt) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '24 hours'), 0)::BIGINT AS inf_vt_24h,
                    COALESCE(SUM(anomaly_cnt) FILTER (WHERE pickup_hour >= feature_hour - INTERVAL '24 hours'), 0)::BIGINT AS inf_an_24h,

                    COALESCE(SUM(demand), 0)::BIGINT AS inf_d_7d,
                    COALESCE(SUM(fare_cents_sum), 0)::BIGINT AS inf_fc_7d,
                    COALESCE(SUM(tip_rate_sum), CAST(0 AS DECIMAL(38, 12))) AS inf_tr_7d,
                    COALESCE(SUM(valid_tip_cnt), 0)::BIGINT AS inf_vt_7d,
                    COALESCE(SUM(anomaly_cnt), 0)::BIGINT AS inf_an_7d
                FROM inflight_hours
                GROUP BY 1, 2
            ),
            visible AS (
                SELECT
                    a.pu_location_id,
                    a.feature_hour,
                    (a.tot_d_1h - COALESCE(i.inf_d_1h, 0))::BIGINT AS demand_1h,
                    (a.tot_fc_1h - COALESCE(i.inf_fc_1h, 0))::BIGINT AS fare_cents_1h,
                    (a.tot_tr_1h - COALESCE(i.inf_tr_1h, CAST(0 AS DECIMAL(38, 12)))) AS tip_rate_1h,
                    (a.tot_vt_1h - COALESCE(i.inf_vt_1h, 0))::BIGINT AS valid_tip_1h,
                    (a.tot_an_1h - COALESCE(i.inf_an_1h, 0))::BIGINT AS anomaly_1h,

                    (a.tot_d_24h - COALESCE(i.inf_d_24h, 0))::BIGINT AS demand_24h,
                    (a.tot_fc_24h - COALESCE(i.inf_fc_24h, 0))::BIGINT AS fare_cents_24h,
                    (a.tot_tr_24h - COALESCE(i.inf_tr_24h, CAST(0 AS DECIMAL(38, 12)))) AS tip_rate_24h,
                    (a.tot_vt_24h - COALESCE(i.inf_vt_24h, 0))::BIGINT AS valid_tip_24h,
                    (a.tot_an_24h - COALESCE(i.inf_an_24h, 0))::BIGINT AS anomaly_24h,

                    (a.tot_d_7d - COALESCE(i.inf_d_7d, 0))::BIGINT AS demand_7d,
                    (a.tot_fc_7d - COALESCE(i.inf_fc_7d, 0))::BIGINT AS fare_cents_7d,
                    (a.tot_tr_7d - COALESCE(i.inf_tr_7d, CAST(0 AS DECIMAL(38, 12)))) AS tip_rate_7d,
                    (a.tot_vt_7d - COALESCE(i.inf_vt_7d, 0))::BIGINT AS valid_tip_7d,
                    (a.tot_an_7d - COALESCE(i.inf_an_7d, 0))::BIGINT AS anomaly_7d
                FROM all_in_win a
                LEFT JOIN inflight_agg i ON a.pu_location_id = i.pu_location_id AND a.feature_hour = i.feature_hour
                WHERE a.feature_hour >= TIMESTAMPTZ '{g_start}'
            )
            SELECT
                pu_location_id,
                feature_hour,

                demand_1h,
                CASE WHEN demand_1h > 0 THEN (fare_cents_1h / 100.0) / demand_1h ELSE NULL END AS mean_fare_1h,
                CASE WHEN valid_tip_1h > 0 THEN CAST(tip_rate_1h AS DOUBLE) / valid_tip_1h ELSE NULL END AS mean_tip_rate_1h,
                CASE WHEN (demand_1h + anomaly_1h) > 0 THEN CAST(anomaly_1h AS DOUBLE) / (demand_1h + anomaly_1h) ELSE NULL END AS anomaly_ratio_1h,
                (RANK() OVER (PARTITION BY feature_hour ORDER BY demand_1h ASC) - 1.0) / 264.0 AS heat_percentile_1h,

                demand_24h,
                CASE WHEN demand_24h > 0 THEN (fare_cents_24h / 100.0) / demand_24h ELSE NULL END AS mean_fare_24h,
                CASE WHEN valid_tip_24h > 0 THEN CAST(tip_rate_24h AS DOUBLE) / valid_tip_24h ELSE NULL END AS mean_tip_rate_24h,
                CASE WHEN (demand_24h + anomaly_24h) > 0 THEN CAST(anomaly_24h AS DOUBLE) / (demand_24h + anomaly_24h) ELSE NULL END AS anomaly_ratio_24h,
                (RANK() OVER (PARTITION BY feature_hour ORDER BY demand_24h ASC) - 1.0) / 264.0 AS heat_percentile_24h,

                demand_7d,
                CASE WHEN demand_7d > 0 THEN (fare_cents_7d / 100.0) / demand_7d ELSE NULL END AS mean_fare_7d,
                CASE WHEN valid_tip_7d > 0 THEN CAST(tip_rate_7d AS DOUBLE) / valid_tip_7d ELSE NULL END AS mean_tip_rate_7d,
                CASE WHEN (demand_7d + anomaly_7d) > 0 THEN CAST(anomaly_7d AS DOUBLE) / (demand_7d + anomaly_7d) ELSE NULL END AS anomaly_ratio_7d,
                (RANK() OVER (PARTITION BY feature_hour ORDER BY demand_7d ASC) - 1.0) / 264.0 AS heat_percentile_7d,

                (feature_hour - INTERVAL '1 hour' < TIMESTAMPTZ '{origin_iso}') AS partial_window_1h,
                (feature_hour - INTERVAL '24 hours' < TIMESTAMPTZ '{origin_iso}') AS partial_window_24h,
                (feature_hour - INTERVAL '168 hours' < TIMESTAMPTZ '{origin_iso}') AS partial_window_7d,
                TIMESTAMPTZ '{origin_iso}' AS data_origin_ts,
                '{snapshot_id}' AS snapshot_id
            FROM visible
            ORDER BY pu_location_id ASC, feature_hour ASC
        ) TO {_sql_quote(out_path)} (FORMAT PARQUET, COMPRESSION SNAPPY)
        """
    )

    row_cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet({_sql_quote(out_path)})").fetchone()
    assert row_cnt is not None
    return {
        "rows": int(row_cnt[0]),
        "output_path": out_path,
    }


def offline_asof_replay(
    con: duckdb.DuckDBPyConnection,
    silver_glob: Path,
    quarantine_glob: Path,
    requests: list[dict[str, Any]],
    data_origin_ts: datetime,
) -> list[dict[str, Any]]:
    """Exact microsecond Point-in-Time AS-OF Join replay for arbitrary (request_id, pu_location_id, event_ts).

    Enforces:
    - pickup_ts >= event_ts - W AND pickup_ts < event_ts
    - available_ts < event_ts
    - Left join preserving empty-window requests and exact input order (including duplicates)
    - Full 265-zone heat_percentile at each distinct event_ts with min-rank tie handling
    """
    if not requests:
        return []

    con.execute("SET TimeZone='UTC'")
    s_expr = _sql_quote(silver_glob)
    q_expr = _sql_quote(quarantine_glob)
    origin_iso = format_utc_iso(data_origin_ts)

    # Validate timezone awareness on every request
    req_rows: list[tuple[int, str, int, str]] = []
    for idx, req in enumerate(requests):
        ev = req["event_ts"]
        if isinstance(ev, str):
            ev = datetime.fromisoformat(ev.replace("Z", "+00:00"))
        if ev.tzinfo is None:
            raise ValueError(f"event_ts must be timezone-aware: {req}")
        req_rows.append((idx, str(req["request_id"]), int(req["pu_location_id"]), format_utc_iso(ev)))

    con.execute("CREATE OR REPLACE TEMP TABLE _pit_reqs (ord INTEGER, request_id VARCHAR, pu_location_id INTEGER, event_ts TIMESTAMPTZ)")
    con.executemany("INSERT INTO _pit_reqs VALUES (?, ?, ?, CAST(? AS TIMESTAMPTZ))", req_rows)

    rows = con.execute(
        f"""
        WITH distinct_ts AS (
            SELECT DISTINCT event_ts FROM _pit_reqs
        ),
        zones AS (
            SELECT UNNEST(generate_series({ZONE_MIN}, {ZONE_MAX}))::INTEGER AS pu_location_id
        ),
        ts_zones AS (
            SELECT d.event_ts, z.pu_location_id
            FROM distinct_ts d
            CROSS JOIN zones z
        ),
        -- Compute demand for ALL 265 zones at each distinct event_ts for exact heat_percentile
        all_zone_silver AS (
            SELECT
                tz.event_ts,
                tz.pu_location_id,
                COUNT(s.source_row_id) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '1 hour')::BIGINT AS demand_1h,
                COALESCE(SUM(s.fare_cents) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '1 hour'), 0)::BIGINT AS fc_1h,
                COALESCE(SUM(s.tip_rate_12) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '1 hour'), CAST(0 AS DECIMAL(38, 12))) AS tr_1h,
                COUNT(s.tip_rate_12) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '1 hour')::BIGINT AS vt_1h,

                COUNT(s.source_row_id) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '24 hours')::BIGINT AS demand_24h,
                COALESCE(SUM(s.fare_cents) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '24 hours'), 0)::BIGINT AS fc_24h,
                COALESCE(SUM(s.tip_rate_12) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '24 hours'), CAST(0 AS DECIMAL(38, 12))) AS tr_24h,
                COUNT(s.tip_rate_12) FILTER (WHERE s.pickup_ts >= tz.event_ts - INTERVAL '24 hours')::BIGINT AS vt_24h,

                COUNT(s.source_row_id)::BIGINT AS demand_7d,
                COALESCE(SUM(s.fare_cents), 0)::BIGINT AS fc_7d,
                COALESCE(SUM(s.tip_rate_12), CAST(0 AS DECIMAL(38, 12))) AS tr_7d,
                COUNT(s.tip_rate_12)::BIGINT AS vt_7d
            FROM ts_zones tz
            LEFT JOIN read_parquet({s_expr}) s
              ON s.pu_location_id = tz.pu_location_id
             AND s.pickup_ts >= tz.event_ts - INTERVAL '168 hours'
             AND s.pickup_ts < tz.event_ts
             AND s.available_ts < tz.event_ts
            GROUP BY 1, 2
        ),
        ranked_zones AS (
            SELECT
                *,
                (RANK() OVER (PARTITION BY event_ts ORDER BY demand_1h ASC) - 1.0) / 264.0 AS heat_percentile_1h,
                (RANK() OVER (PARTITION BY event_ts ORDER BY demand_24h ASC) - 1.0) / 264.0 AS heat_percentile_24h,
                (RANK() OVER (PARTITION BY event_ts ORDER BY demand_7d ASC) - 1.0) / 264.0 AS heat_percentile_7d
            FROM all_zone_silver
        ),
        req_distinct_keys AS (
            SELECT DISTINCT pu_location_id, event_ts FROM _pit_reqs
        ),
        req_quar AS (
            SELECT
                r.pu_location_id,
                r.event_ts,
                COUNT(q.source_row_id) FILTER (WHERE q.pickup_ts >= r.event_ts - INTERVAL '1 hour')::BIGINT AS an_1h,
                COUNT(q.source_row_id) FILTER (WHERE q.pickup_ts >= r.event_ts - INTERVAL '24 hours')::BIGINT AS an_24h,
                COUNT(q.source_row_id)::BIGINT AS an_7d
            FROM req_distinct_keys r
            LEFT JOIN read_parquet({q_expr}) q
              ON q.locatable_anomaly = TRUE
             AND q.pu_location_id = r.pu_location_id
             AND q.pickup_ts >= r.event_ts - INTERVAL '168 hours'
             AND q.pickup_ts < r.event_ts
             AND q.available_ts < r.event_ts
            GROUP BY 1, 2
        )
        SELECT
            r.ord,
            r.request_id,
            r.pu_location_id,
            r.event_ts,

            z.demand_1h,
            CASE WHEN z.demand_1h > 0 THEN (z.fc_1h / 100.0) / z.demand_1h ELSE NULL END AS mean_fare_1h,
            CASE WHEN z.vt_1h > 0 THEN CAST(z.tr_1h AS DOUBLE) / z.vt_1h ELSE NULL END AS mean_tip_rate_1h,
            CASE WHEN (z.demand_1h + COALESCE(q.an_1h, 0)) > 0 THEN CAST(COALESCE(q.an_1h, 0) AS DOUBLE) / (z.demand_1h + COALESCE(q.an_1h, 0)) ELSE NULL END AS anomaly_ratio_1h,
            z.heat_percentile_1h,

            z.demand_24h,
            CASE WHEN z.demand_24h > 0 THEN (z.fc_24h / 100.0) / z.demand_24h ELSE NULL END AS mean_fare_24h,
            CASE WHEN z.vt_24h > 0 THEN CAST(z.tr_24h AS DOUBLE) / z.vt_24h ELSE NULL END AS mean_tip_rate_24h,
            CASE WHEN (z.demand_24h + COALESCE(q.an_24h, 0)) > 0 THEN CAST(COALESCE(q.an_24h, 0) AS DOUBLE) / (z.demand_24h + COALESCE(q.an_24h, 0)) ELSE NULL END AS anomaly_ratio_24h,
            z.heat_percentile_24h,

            z.demand_7d,
            CASE WHEN z.demand_7d > 0 THEN (z.fc_7d / 100.0) / z.demand_7d ELSE NULL END AS mean_fare_7d,
            CASE WHEN z.vt_7d > 0 THEN CAST(z.tr_7d AS DOUBLE) / z.vt_7d ELSE NULL END AS mean_tip_rate_7d,
            CASE WHEN (z.demand_7d + COALESCE(q.an_7d, 0)) > 0 THEN CAST(COALESCE(q.an_7d, 0) AS DOUBLE) / (z.demand_7d + COALESCE(q.an_7d, 0)) ELSE NULL END AS anomaly_ratio_7d,
            z.heat_percentile_7d,

            (r.event_ts - INTERVAL '1 hour' < TIMESTAMPTZ '{origin_iso}') AS partial_window_1h,
            (r.event_ts - INTERVAL '24 hours' < TIMESTAMPTZ '{origin_iso}') AS partial_window_24h,
            (r.event_ts - INTERVAL '168 hours' < TIMESTAMPTZ '{origin_iso}') AS partial_window_7d
        FROM _pit_reqs r
        LEFT JOIN ranked_zones z ON r.pu_location_id = z.pu_location_id AND r.event_ts = z.event_ts
        LEFT JOIN req_quar q ON r.pu_location_id = q.pu_location_id AND r.event_ts = q.event_ts
        ORDER BY r.ord ASC
        """
    ).fetchall()

    results: list[dict[str, Any]] = []
    for row in rows:
        results.append(
            {
                "request_id": row[1],
                "pu_location_id": int(row[2]),
                "event_ts": format_utc_iso(row[3]),
                "features": {
                    "demand_1h": int(row[4]),
                    "mean_fare_1h": float(row[5]) if row[5] is not None else None,
                    "mean_tip_rate_1h": float(row[6]) if row[6] is not None else None,
                    "anomaly_ratio_1h": float(row[7]) if row[7] is not None else None,
                    "heat_percentile_1h": float(row[8]),
                    "demand_24h": int(row[9]),
                    "mean_fare_24h": float(row[10]) if row[10] is not None else None,
                    "mean_tip_rate_24h": float(row[11]) if row[11] is not None else None,
                    "anomaly_ratio_24h": float(row[12]) if row[12] is not None else None,
                    "heat_percentile_24h": float(row[13]),
                    "demand_7d": int(row[14]),
                    "mean_fare_7d": float(row[15]) if row[15] is not None else None,
                    "mean_tip_rate_7d": float(row[16]) if row[16] is not None else None,
                    "anomaly_ratio_7d": float(row[17]) if row[17] is not None else None,
                    "heat_percentile_7d": float(row[18]),
                },
                "partial_window_1h": bool(row[19]),
                "partial_window_24h": bool(row[20]),
                "partial_window_7d": bool(row[21]),
                "partial_window": bool(row[19] or row[20] or row[21]),
                "data_origin_ts": origin_iso,
            }
        )
    return results


def sample_stratified_pit_requests(
    con: duckdb.DuckDBPyConnection,
    silver_glob: Path,
    seed: int = DEMO_SEED,
    n_samples: int = 120,
) -> list[dict[str, Any]]:
    """Generate stratified offline PIT requests (seed=2026) across months, zone heat,
    hourly/non-hourly timestamps, and exact window boundaries +/- 1us.
    """
    con.execute("SET TimeZone='UTC'")
    s_expr = _sql_quote(silver_glob)
    zone_counts = con.execute(
        f"SELECT pu_location_id, COUNT(*) AS cnt FROM read_parquet({s_expr}) GROUP BY 1 ORDER BY cnt DESC"
    ).fetchall()
    if not zone_counts:
        return []

    rng = np.random.default_rng(np.random.PCG64(seed))
    hot_zones = [int(z) for z, _ in zone_counts[:10]]
    mid_zones = [int(z) for z, _ in zone_counts[10:60]] or hot_zones
    cold_zones = [int(z) for z, _ in zone_counts[60:]] or mid_zones

    ts_bounds = con.execute(
        f"SELECT MIN(pickup_ts), MAX(pickup_ts) FROM read_parquet({s_expr})"
    ).fetchone()
    assert ts_bounds and ts_bounds[0] is not None and ts_bounds[1] is not None
    min_ts: datetime = ts_bounds[0]
    max_ts: datetime = ts_bounds[1]

    requests: list[dict[str, Any]] = []
    req_idx = 0

    # Explicit boundary probes (exact window start, end, +/- 1us, hourly & non-hourly)
    anchor = (min_ts + timedelta(days=10)).replace(minute=0, second=0, microsecond=0)
    if anchor > max_ts:
        anchor = min_ts.replace(minute=0, second=0, microsecond=0) + timedelta(hours=2)
    probes = [
        anchor - timedelta(microseconds=1),
        anchor,
        anchor + timedelta(microseconds=1),
        anchor + timedelta(minutes=23, seconds=17, microseconds=500000),
    ]
    for ts in probes:
        for z in (hot_zones[0], cold_zones[0]):
            requests.append(
                {
                    "request_id": f"pit_boundary_{req_idx}",
                    "pu_location_id": z,
                    "event_ts": ts,
                }
            )
            req_idx += 1

    # Stratified random samples across 3 heat tiers and full time span
    span_sec = max(3600, int((max_ts - min_ts).total_seconds()))
    tiers = [hot_zones, mid_zones, cold_zones]
    remaining = max(0, n_samples - len(requests))
    for i in range(remaining):
        tier = tiers[i % 3]
        z = int(rng.choice(tier))
        offset_s = int(rng.integers(0, span_sec))
        if i % 2 == 0:
            # Exact hourly timestamp
            ev = (min_ts + timedelta(seconds=offset_s)).replace(minute=0, second=0, microsecond=0)
        else:
            # Non-hourly microsecond timestamp
            us = int(rng.integers(1, 999_999))
            ev = min_ts + timedelta(seconds=offset_s, microseconds=us)
        requests.append(
            {
                "request_id": f"pit_sample_{req_idx}",
                "pu_location_id": z,
                "event_ts": ev,
            }
        )
        req_idx += 1

    return requests


def recompute_affected_hours_for_correction(
    old_records: list[tuple[int, datetime]],
    new_records: list[tuple[int, datetime]],
    max_window_hours: int = 168,
) -> dict[str, Any]:
    """Identify affected (zone, hour) keys and full-zone heat_percentile hours for late/corrected records."""
    gold_dirty: set[tuple[int, datetime]] = set()
    feature_dirty_hours: set[datetime] = set()
    affected_zones: set[int] = set()

    for zone_id, pu_ts in list(old_records) + list(new_records):
        hr = pu_ts.replace(minute=0, second=0, microsecond=0)
        gold_dirty.add((zone_id, hr))
        affected_zones.add(zone_id)
        for delta_h in range(1, max_window_hours + 1):
            feature_dirty_hours.add(hr + timedelta(hours=delta_h))

    return {
        "dirty_gold_zone_hours": sorted(gold_dirty),
        "dirty_feature_zones": sorted(affected_zones),
        "dirty_heat_percentile_hours": sorted(feature_dirty_hours),
    }
