"""DuckDB + PyArrow vectorized Bronze, Silver/Quarantine, and Gold transformations."""

from __future__ import annotations

import hashlib
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from lake.contracts import (
    QUARTER_END_UTC,
    QUARTER_START_UTC,
    ZONE_MAX,
    ZONE_MIN,
)
from lake.ingest.source import DiscoveredFile
from lake.time_utils import build_ny_dst_case_sql, format_utc_iso

QUARANTINE_EMPTY_SCHEMA = pa.schema(
    [
        pa.field("source_row_id", pa.string()),
        pa.field("batch_id", pa.string()),
        pa.field("reasons", pa.list_(pa.string())),
        pa.field("pu_location_id", pa.int32()),
        pa.field("pickup_ts", pa.timestamp("us", tz="UTC")),
        pa.field("dropoff_ts", pa.timestamp("us", tz="UTC")),
        pa.field("available_ts", pa.timestamp("us", tz="UTC")),
        pa.field("locatable_anomaly", pa.bool_()),
    ]
)


def _sql_quote(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"


def _build_rg_row_id_sql(file_sha: str, rg_counts: list[int]) -> str:
    """Build DuckDB SQL expression computing sha256(file_sha || ':' || rg || ':' || row_in_rg)."""
    if len(rg_counts) <= 1:
        return f"sha256('{file_sha}:0:' || CAST(row_number() OVER () - 1 AS VARCHAR))"
    rg_cases: list[str] = []
    in_rg_cases: list[str] = []
    offset = 0
    for rg_idx, cnt in enumerate(rg_counts):
        upper = offset + cnt
        rg_cases.append(f"WHEN _f_rn < {upper} THEN {rg_idx}")
        in_rg_cases.append(f"WHEN _f_rn < {upper} THEN _f_rn - {offset}")
        offset = upper
    rg_expr = f"(CASE {' '.join(rg_cases)} ELSE {len(rg_counts) - 1} END)"
    in_rg_expr = f"(CASE {' '.join(in_rg_cases)} ELSE 0 END)"
    return f"sha256('{file_sha}:' || CAST({rg_expr} AS VARCHAR) || ':' || CAST({in_rg_expr} AS VARCHAR))"


def materialize_bronze(
    con: duckdb.DuckDBPyConnection,
    source_dir: Path,
    files: list[DiscoveredFile],
    batch_id: str,
    bronze_dir: Path,
) -> dict[str, Any]:
    """Materialize Bronze Parquet preserving original columns plus source_row_id & batch_id."""
    bronze_dir.mkdir(parents=True, exist_ok=True)
    con.execute("SET TimeZone='UTC'")

    parseable_files = [f for f in files if f.parseable]
    if not parseable_files:
        raise ValueError("No parseable source files available for Bronze materialization")

    subqueries: list[str] = []
    for f in parseable_files:
        full_path = (source_dir / f.relative_path).resolve()
        quoted_path = _sql_quote(full_path)
        rel_escaped = f.relative_path.replace("'", "''")
        part_escaped = f.logical_partition.replace("'", "''")
        if len(f.row_group_row_counts) <= 1:
            row_id_sql = _build_rg_row_id_sql(f.sha256, f.row_group_row_counts)
            subqueries.append(
                f"""
                SELECT
                    *,
                    {row_id_sql} AS source_row_id,
                    '{batch_id}' AS batch_id,
                    '{rel_escaped}' AS source_file,
                    '{part_escaped}' AS source_partition
                FROM read_parquet({quoted_path})
                """
            )
        else:
            row_id_sql = _build_rg_row_id_sql(f.sha256, f.row_group_row_counts)
            subqueries.append(
                f"""
                SELECT
                    * EXCLUDE (_f_rn),
                    {row_id_sql} AS source_row_id,
                    '{batch_id}' AS batch_id,
                    '{rel_escaped}' AS source_file,
                    '{part_escaped}' AS source_partition
                FROM (
                    SELECT *, row_number() OVER () - 1 AS _f_rn
                    FROM read_parquet({quoted_path})
                )
                """
            )

    union_sql = "\nUNION ALL BY NAME\n".join(subqueries)
    out_file = bronze_dir / "bronze_part_000.parquet"
    con.execute(
        f"""
        COPY (
            {union_sql}
        ) TO {_sql_quote(out_file)} (FORMAT PARQUET, COMPRESSION SNAPPY)
        """
    )

    stats = con.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT source_row_id) FROM read_parquet({_sql_quote(out_file)})"
    ).fetchone()
    assert stats is not None
    bronze_rows, distinct_keys = int(stats[0]), int(stats[1])
    if bronze_rows != distinct_keys:
        raise AssertionError(f"Duplicate source_row_id in Bronze: {bronze_rows} != {distinct_keys}")
    return {
        "bronze_rows": bronze_rows,
        "distinct_keys": distinct_keys,
        "output_path": out_file,
    }


def classify_bronze_to_silver_quarantine(
    con: duckdb.DuckDBPyConnection,
    bronze_glob: Path,
    silver_dir: Path,
    quarantine_dir: Path,
    quarter_start_utc: datetime = QUARTER_START_UTC,
    quarter_end_utc: datetime = QUARTER_END_UTC,
    wall_clock_tz: str = "America/New_York",
) -> dict[str, Any]:
    """Split Bronze into mutually exclusive Silver and Quarantine layers with full key conservation."""
    silver_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    con.execute("SET TimeZone='UTC'")

    bronze_expr = _sql_quote(bronze_glob)
    cols = [row[0] for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet({bronze_expr})").fetchall()]
    has_known_ingest = "known_ingest_ts" in cols

    q_start_iso = format_utc_iso(quarter_start_utc)
    q_end_iso = format_utc_iso(quarter_end_utc)

    if wall_clock_tz == "America/New_York":
        pu_invalid_sql, pu_utc_sql = build_ny_dst_case_sql("CAST(tpep_pickup_datetime AS TIMESTAMP)")
        do_invalid_sql, do_utc_sql = build_ny_dst_case_sql("CAST(tpep_dropoff_datetime AS TIMESTAMP)")
    else:
        pu_invalid_sql = "FALSE"
        do_invalid_sql = "FALSE"
        pu_utc_sql = "CAST(tpep_pickup_datetime AS TIMESTAMPTZ)"
        do_utc_sql = "CAST(tpep_dropoff_datetime AS TIMESTAMPTZ)"

    if has_known_ingest:
        avail_silver_sql = "CASE WHEN known_ingest_ts IS NOT NULL THEN GREATEST(dropoff_ts, CAST(known_ingest_ts AS TIMESTAMPTZ)) ELSE dropoff_ts END"
        avail_quar_sql = (
            "CASE WHEN pu_location_id IS NOT NULL AND pickup_ts IS NOT NULL AND dropoff_ts IS NOT NULL "
            "THEN GREATEST(pickup_ts, dropoff_ts, COALESCE(CAST(known_ingest_ts AS TIMESTAMPTZ), dropoff_ts)) "
            "ELSE NULL END"
        )
    else:
        avail_silver_sql = "dropoff_ts"
        avail_quar_sql = (
            "CASE WHEN pu_location_id IS NOT NULL AND pickup_ts IS NOT NULL AND dropoff_ts IS NOT NULL "
            "THEN GREATEST(pickup_ts, dropoff_ts) "
            "ELSE NULL END"
        )

    known_ingest_select = ", known_ingest_ts" if has_known_ingest else ""

    con.execute(
        f"""
        CREATE OR REPLACE TEMP VIEW _classified AS
        WITH base AS (
            SELECT
                source_row_id,
                batch_id,
                CAST(VendorID AS INTEGER) AS vendor_id,
                CAST(PULocationID AS INTEGER) AS raw_pu_location_id,
                CASE WHEN PULocationID BETWEEN {ZONE_MIN} AND {ZONE_MAX} THEN CAST(PULocationID AS INTEGER) ELSE NULL END AS pu_location_id,
                CAST(DOLocationID AS INTEGER) AS do_location_id,
                CAST(RatecodeID AS BIGINT) AS ratecode_id,
                CAST(payment_type AS BIGINT) AS payment_type,
                tpep_pickup_datetime,
                tpep_dropoff_datetime,
                {pu_invalid_sql} AS pu_invalid_dst,
                {do_invalid_sql} AS do_invalid_dst,
                {pu_utc_sql} AS pickup_ts,
                {do_utc_sql} AS dropoff_ts,
                CAST(passenger_count AS BIGINT) AS passenger_count,
                CAST(trip_distance AS DOUBLE) AS trip_distance,
                CAST(fare_amount AS DOUBLE) AS raw_fare_amount,
                CAST(tip_amount AS DOUBLE) AS raw_tip_amount,
                CAST(total_amount AS DOUBLE) AS raw_total_amount,
                CAST(congestion_surcharge AS DOUBLE) AS raw_congestion_surcharge
                {known_ingest_select}
            FROM read_parquet({bronze_expr})
        ),
        evaluated AS (
            SELECT
                *,
                list_filter(
                    [
                        CASE WHEN raw_pu_location_id IS NULL OR tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL THEN 'null_key' ELSE NULL END,
                        CASE WHEN raw_pu_location_id IS NOT NULL AND (raw_pu_location_id < {ZONE_MIN} OR raw_pu_location_id > {ZONE_MAX}) THEN 'invalid_zone' ELSE NULL END,
                        CASE WHEN pu_invalid_dst THEN 'invalid_pickup_ts' ELSE NULL END,
                        CASE WHEN do_invalid_dst THEN 'invalid_dropoff_ts' ELSE NULL END,
                        CASE WHEN pickup_ts IS NOT NULL AND (pickup_ts < TIMESTAMPTZ '{q_start_iso}' OR pickup_ts >= TIMESTAMPTZ '{q_end_iso}') THEN 'pickup_out_of_quarter' ELSE NULL END,
                        CASE WHEN raw_fare_amount IS NULL OR isnan(raw_fare_amount) OR isinf(raw_fare_amount)
                               OR raw_tip_amount IS NULL OR isnan(raw_tip_amount) OR isinf(raw_tip_amount)
                               OR raw_total_amount IS NULL OR isnan(raw_total_amount) OR isinf(raw_total_amount)
                             THEN 'non_finite_amount' ELSE NULL END,
                        CASE WHEN raw_fare_amount IS NOT NULL AND NOT isnan(raw_fare_amount) AND raw_fare_amount < 0 THEN 'negative_fare' ELSE NULL END,
                        CASE WHEN pickup_ts IS NOT NULL AND dropoff_ts IS NOT NULL AND dropoff_ts <= pickup_ts THEN 'non_positive_duration' ELSE NULL END,
                        CASE WHEN pickup_ts IS NOT NULL AND dropoff_ts IS NOT NULL AND (epoch(dropoff_ts) - epoch(pickup_ts)) > 86400 THEN 'duration_over_24h' ELSE NULL END
                    ],
                    x -> x IS NOT NULL
                ) AS reasons
            FROM base
        )
        SELECT * FROM evaluated
        """
    )

    silver_out = silver_dir / "silver_part_000.parquet"
    quarantine_out = quarantine_dir / "quarantine_part_000.parquet"

    con.execute(
        f"""
        COPY (
            SELECT
                source_row_id,
                batch_id,
                vendor_id,
                pu_location_id,
                do_location_id,
                ratecode_id,
                payment_type,
                pickup_ts,
                dropoff_ts,
                {avail_silver_sql} AS available_ts,
                passenger_count,
                trip_distance,
                ROUND(raw_fare_amount, 2) AS fare_amount,
                ROUND(raw_tip_amount, 2) AS tip_amount,
                ROUND(raw_total_amount, 2) AS total_amount,
                ROUND(COALESCE(CASE WHEN raw_congestion_surcharge IS NULL OR isnan(raw_congestion_surcharge) OR isinf(raw_congestion_surcharge) THEN 0.0 ELSE raw_congestion_surcharge END, 0.0), 2) AS congestion_surcharge,
                CAST(ROUND(ROUND(raw_fare_amount, 2) * 100.0) AS BIGINT) AS fare_cents,
                CASE
                    WHEN ROUND(raw_fare_amount, 2) > 0 AND ROUND(raw_tip_amount, 2) >= 0
                    THEN ROUND(CAST(ROUND(raw_tip_amount, 2) AS DECIMAL(38, 12)) / CAST(ROUND(raw_fare_amount, 2) AS DECIMAL(38, 12)), 12)
                    ELSE NULL
                END AS tip_rate_12
            FROM _classified
            WHERE len(reasons) = 0
        ) TO {_sql_quote(silver_out)} (FORMAT PARQUET, COMPRESSION SNAPPY)
        """
    )

    quar_cnt_row = con.execute("SELECT COUNT(*) FROM _classified WHERE len(reasons) > 0").fetchone()
    assert quar_cnt_row is not None
    quar_cnt = int(quar_cnt_row[0])

    if quar_cnt > 0:
        con.execute(
            f"""
            COPY (
                SELECT
                    source_row_id,
                    batch_id,
                    reasons,
                    pu_location_id,
                    pickup_ts,
                    dropoff_ts,
                    {avail_quar_sql} AS available_ts,
                    (pu_location_id IS NOT NULL AND pickup_ts IS NOT NULL AND ({avail_quar_sql}) IS NOT NULL) AS locatable_anomaly
                FROM _classified
                WHERE len(reasons) > 0
            ) TO {_sql_quote(quarantine_out)} (FORMAT PARQUET, COMPRESSION SNAPPY)
            """
        )
    else:
        empty_tbl = pa.Table.from_pylist([], schema=QUARANTINE_EMPTY_SCHEMA)
        pq.write_table(empty_tbl, quarantine_out, compression="snappy")

    # Strict pre-publish conservation and disjointness assertions
    check = con.execute(
        f"""
        WITH b AS (SELECT source_row_id FROM read_parquet({bronze_expr})),
             s AS (SELECT source_row_id FROM read_parquet({_sql_quote(silver_out)})),
             q AS (SELECT source_row_id FROM read_parquet({_sql_quote(quarantine_out)}))
        SELECT
            (SELECT COUNT(*) FROM b) AS bronze_rows,
            (SELECT COUNT(DISTINCT source_row_id) FROM b) AS bronze_distinct,
            (SELECT COUNT(*) FROM s) AS silver_rows,
            (SELECT COUNT(DISTINCT source_row_id) FROM s) AS silver_distinct,
            (SELECT COUNT(*) FROM q) AS quarantine_rows,
            (SELECT COUNT(DISTINCT source_row_id) FROM q) AS quarantine_distinct,
            (SELECT COUNT(*) FROM (SELECT source_row_id FROM s INTERSECT SELECT source_row_id FROM q)) AS overlap_cnt,
            (SELECT COUNT(*) FROM (SELECT source_row_id FROM b EXCEPT (SELECT source_row_id FROM s UNION ALL SELECT source_row_id FROM q))) AS missing_from_union,
            (SELECT COUNT(*) FROM ((SELECT source_row_id FROM s UNION ALL SELECT source_row_id FROM q) EXCEPT SELECT source_row_id FROM b)) AS extra_in_union
        """
    ).fetchone()
    assert check is not None
    (
        bronze_rows,
        bronze_distinct,
        silver_rows,
        silver_distinct,
        quarantine_rows,
        quarantine_distinct,
        overlap_cnt,
        missing_from_union,
        extra_in_union,
    ) = [int(x) for x in check]

    if not (
        bronze_rows == bronze_distinct
        and silver_rows == silver_distinct
        and quarantine_rows == quarantine_distinct
        and silver_rows + quarantine_rows == bronze_rows
        and overlap_cnt == 0
        and missing_from_union == 0
        and extra_in_union == 0
    ):
        raise AssertionError(
            f"Key conservation violated: bronze={bronze_rows}/{bronze_distinct}, "
            f"silver={silver_rows}/{silver_distinct}, quarantine={quarantine_rows}/{quarantine_distinct}, "
            f"overlap={overlap_cnt}, missing={missing_from_union}, extra={extra_in_union}"
        )

    # Event range & reason breakdown
    ev = con.execute(
        f"SELECT MIN(pickup_ts), MAX(pickup_ts) FROM read_parquet({_sql_quote(silver_out)})"
    ).fetchone()
    reason_rows = con.execute(
        f"""
        SELECT r AS reason, COUNT(*) AS cnt
        FROM (SELECT UNNEST(reasons) AS r FROM read_parquet({_sql_quote(quarantine_out)}))
        GROUP BY 1 ORDER BY cnt DESC
        """
    ).fetchall()

    return {
        "bronze_rows": bronze_rows,
        "silver_rows": silver_rows,
        "quarantine_rows": quarantine_rows,
        "conservation_verified": True,
        "event_start_ts": format_utc_iso(ev[0]) if ev and ev[0] is not None else None,
        "event_end_ts": format_utc_iso(ev[1]) if ev and ev[1] is not None else None,
        "quarantine_reasons": {str(r): int(c) for r, c in reason_rows},
        "silver_path": silver_out,
        "quarantine_path": quarantine_out,
    }


def build_gold_layer(
    con: duckdb.DuckDBPyConnection,
    silver_glob: Path,
    quarantine_glob: Path,
    gold_dir: Path,
    snapshot_id: str,
    grid_start_hour_utc: datetime,
    grid_end_hour_utc: datetime,
) -> dict[str, Any]:
    """Build complete (pu_location_id, hour_start) Gold grid with sums, counts, and NULL empty means."""
    gold_dir.mkdir(parents=True, exist_ok=True)
    con.execute("SET TimeZone='UTC'")

    g_start = format_utc_iso(grid_start_hour_utc)
    g_end = format_utc_iso(grid_end_hour_utc)
    gold_out = gold_dir / "gold_part_000.parquet"

    con.execute(
        f"""
        COPY (
            WITH zones AS (
                SELECT UNNEST(generate_series({ZONE_MIN}, {ZONE_MAX}))::INTEGER AS pu_location_id
            ),
            hours AS (
                SELECT UNNEST(generate_series(
                    TIMESTAMPTZ '{g_start}',
                    TIMESTAMPTZ '{g_end}',
                    INTERVAL '1 hour'
                )) AS hour_start
            ),
            grid AS (
                SELECT z.pu_location_id, h.hour_start
                FROM zones z
                CROSS JOIN hours h
            ),
            silver_agg AS (
                SELECT
                    pu_location_id,
                    date_trunc('hour', pickup_ts) AS hour_start,
                    COUNT(*)::BIGINT AS demand,
                    ROUND(COALESCE(SUM(total_amount), 0.0), 2) AS total_revenue,
                    ROUND(COALESCE(SUM(tip_amount), 0.0), 2) AS tip_sum,
                    ROUND(COALESCE(SUM(congestion_surcharge), 0.0), 2) AS congestion_surcharge_sum,
                    COUNT(*) FILTER (WHERE fare_amount > 0)::BIGINT AS priced_rows,
                    ROUND(COALESCE(SUM(fare_amount), 0.0), 2) AS fare_sum,
                    COALESCE(SUM(fare_cents), 0)::BIGINT AS fare_cents_sum,
                    COALESCE(SUM(tip_rate_12), CAST(0 AS DECIMAL(38, 12))) AS tip_rate_sum,
                    COUNT(tip_rate_12)::BIGINT AS valid_tip_rate_count
                FROM read_parquet({_sql_quote(silver_glob)})
                GROUP BY 1, 2
            ),
            quar_agg AS (
                SELECT
                    pu_location_id,
                    date_trunc('hour', pickup_ts) AS hour_start,
                    COUNT(*)::BIGINT AS locatable_anomaly_count
                FROM read_parquet({_sql_quote(quarantine_glob)})
                WHERE locatable_anomaly = TRUE
                GROUP BY 1, 2
            )
            SELECT
                g.pu_location_id,
                g.hour_start,
                COALESCE(s.demand, 0)::BIGINT AS demand,
                COALESCE(s.total_revenue, 0.0)::DOUBLE AS total_revenue,
                COALESCE(s.tip_sum, 0.0)::DOUBLE AS tip_sum,
                COALESCE(s.congestion_surcharge_sum, 0.0)::DOUBLE AS congestion_surcharge_sum,
                COALESCE(s.priced_rows, 0)::BIGINT AS priced_rows,
                COALESCE(s.fare_sum, 0.0)::DOUBLE AS fare_sum,
                COALESCE(s.fare_cents_sum, 0)::BIGINT AS fare_cents_sum,
                CAST(COALESCE(s.tip_rate_sum, CAST(0 AS DECIMAL(38, 12))) AS DECIMAL(38, 12)) AS tip_rate_sum,
                COALESCE(s.valid_tip_rate_count, 0)::BIGINT AS valid_tip_rate_count,
                COALESCE(q.locatable_anomaly_count, 0)::BIGINT AS locatable_anomaly_count,
                (COALESCE(s.demand, 0) + COALESCE(q.locatable_anomaly_count, 0))::BIGINT AS candidate_count,
                CASE WHEN COALESCE(s.demand, 0) > 0 THEN (s.fare_cents_sum / 100.0) / s.demand ELSE NULL END AS mean_fare,
                CASE WHEN COALESCE(s.valid_tip_rate_count, 0) > 0 THEN CAST(s.tip_rate_sum AS DOUBLE) / s.valid_tip_rate_count ELSE NULL END AS mean_tip_rate,
                '{snapshot_id}' AS snapshot_id
            FROM grid g
            LEFT JOIN silver_agg s ON g.pu_location_id = s.pu_location_id AND g.hour_start = s.hour_start
            LEFT JOIN quar_agg q ON g.pu_location_id = q.pu_location_id AND g.hour_start = q.hour_start
            ORDER BY g.pu_location_id ASC, g.hour_start ASC
        ) TO {_sql_quote(gold_out)} (FORMAT PARQUET, COMPRESSION SNAPPY)
        """
    )

    stats = con.execute(
        f"""
        SELECT COUNT(*), COALESCE(SUM(demand), 0), COALESCE(SUM(locatable_anomaly_count), 0)
        FROM read_parquet({_sql_quote(gold_out)})
        """
    ).fetchone()
    assert stats is not None
    digest = compute_gold_ordered_digest(con, gold_out)
    return {
        "gold_rows": int(stats[0]),
        "gold_demand_sum": int(stats[1]),
        "gold_locatable_anomaly_sum": int(stats[2]),
        "gold_ordered_digest": digest,
        "gold_path": gold_out,
    }


def compute_gold_ordered_digest(con: duckdb.DuckDBPyConnection, gold_path: Path) -> str:
    """Compute a deterministic SHA-256 digest of all Gold rows in (pu_location_id, hour_start) order."""
    con.execute("SET TimeZone='UTC'")
    row = con.execute(
        f"""
        WITH per_zone AS (
            SELECT
                pu_location_id,
                md5(string_agg(
                    CAST(pu_location_id AS VARCHAR) || '|' ||
                    CAST(epoch_us(hour_start) AS VARCHAR) || '|' ||
                    CAST(demand AS VARCHAR) || '|' ||
                    CAST(fare_cents_sum AS VARCHAR) || '|' ||
                    CAST(tip_rate_sum AS VARCHAR) || '|' ||
                    CAST(valid_tip_rate_count AS VARCHAR) || '|' ||
                    CAST(locatable_anomaly_count AS VARCHAR) || '|' ||
                    COALESCE(snapshot_id, ''),
                    ',' ORDER BY hour_start ASC
                )) AS zone_md5
            FROM read_parquet({_sql_quote(gold_path)})
            GROUP BY pu_location_id
        )
        SELECT string_agg(CAST(pu_location_id AS VARCHAR) || ':' || zone_md5, ',' ORDER BY pu_location_id ASC)
        FROM per_zone
        """
    ).fetchone()
    payload = (row[0] if row and row[0] else "").encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
