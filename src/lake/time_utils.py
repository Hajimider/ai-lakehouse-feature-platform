"""Exact America/New_York wall-clock to UTC microsecond conversion & DST detection."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache

from lake.contracts import NY_TZ, UTC


@dataclass(frozen=True)
class YearDSTBounds:
    year: int
    spring_gap_start: datetime  # naive local NY
    spring_gap_end: datetime  # naive local NY
    fall_ambig_start: datetime  # naive local NY
    fall_ambig_end: datetime  # naive local NY


@lru_cache(maxsize=64)
def get_ny_dst_bounds(year: int) -> YearDSTBounds:
    """Compute exact spring-forward nonexistent gap and fall-back ambiguous fold for a year."""
    # Search March (spring) and November (fall) hour by hour in UTC using stdlib zoneinfo
    spring_gap_start: datetime | None = None
    spring_gap_end: datetime | None = None
    fall_ambig_start: datetime | None = None
    fall_ambig_end: datetime | None = None

    # Spring transition: Feb 15 .. May 15
    cur = datetime(year, 2, 15, 0, 0, tzinfo=UTC)
    end_spring = datetime(year, 5, 15, 0, 0, tzinfo=UTC)
    prev_off = cur.astimezone(NY_TZ).utcoffset()
    while cur < end_spring:
        nxt = cur + timedelta(hours=1)
        nxt_off = nxt.astimezone(NY_TZ).utcoffset()
        if nxt_off != prev_off and nxt_off > prev_off:
            # Transition happens at nxt (in UTC)
            spring_gap_start = (nxt + prev_off).replace(tzinfo=None)
            spring_gap_end = (nxt + nxt_off).replace(tzinfo=None)
            break
        cur = nxt
        prev_off = nxt_off

    # Fall transition: Sep 15 .. Dec 15
    cur = datetime(year, 9, 15, 0, 0, tzinfo=UTC)
    end_fall = datetime(year, 12, 15, 0, 0, tzinfo=UTC)
    prev_off = cur.astimezone(NY_TZ).utcoffset()
    while cur < end_fall:
        nxt = cur + timedelta(hours=1)
        nxt_off = nxt.astimezone(NY_TZ).utcoffset()
        if nxt_off != prev_off and nxt_off < prev_off:
            # Transition happens at nxt (in UTC); ambiguous local window is [nxt+nxt_off, nxt+prev_off)
            fall_ambig_start = (nxt + nxt_off).replace(tzinfo=None)
            fall_ambig_end = (nxt + prev_off).replace(tzinfo=None)
            break
        cur = nxt
        prev_off = nxt_off

    assert spring_gap_start and spring_gap_end and fall_ambig_start and fall_ambig_end
    return YearDSTBounds(
        year=year,
        spring_gap_start=spring_gap_start,
        spring_gap_end=spring_gap_end,
        fall_ambig_start=fall_ambig_start,
        fall_ambig_end=fall_ambig_end,
    )


def ny_wall_to_utc(naive_local: datetime) -> tuple[datetime | None, str]:
    """Convert a naive America/New_York wall-clock datetime to UTC.

    Returns (utc_dt, status) where status is 'ok', 'nonexistent', or 'ambiguous'.
    """
    if naive_local.tzinfo is not None:
        naive_local = naive_local.astimezone(UTC).replace(tzinfo=None)
    bounds = get_ny_dst_bounds(naive_local.year)
    if bounds.spring_gap_start <= naive_local < bounds.spring_gap_end:
        return None, "nonexistent"
    if bounds.fall_ambig_start <= naive_local < bounds.fall_ambig_end:
        return None, "ambiguous"
    if bounds.spring_gap_end <= naive_local < bounds.fall_ambig_start:
        # EDT = UTC-4
        return (naive_local + timedelta(hours=4)).replace(tzinfo=UTC), "ok"
    # EST = UTC-5
    return (naive_local + timedelta(hours=5)).replace(tzinfo=UTC), "ok"


def build_ny_dst_case_sql(naive_col: str, years: tuple[int, ...] = (2023, 2024, 2025)) -> tuple[str, str]:
    """Build DuckDB SQL expressions (under SET TimeZone='UTC') for:
    1) invalid_dst_expr: BOOLEAN (TRUE if naive_col falls in nonexistent or ambiguous NY DST window)
    2) utc_ts_expr: TIMESTAMPTZ (exact UTC microsecond timestamp, NULL if invalid or NULL input)

    Uses exact IANA transitions for the given years (plus fallback EST=+5h outside range).
    """
    invalid_clauses: list[str] = []
    edt_clauses: list[str] = []
    for yr in years:
        b = get_ny_dst_bounds(yr)
        sg_s = b.spring_gap_start.strftime("%Y-%m-%d %H:%M:%S")
        sg_e = b.spring_gap_end.strftime("%Y-%m-%d %H:%M:%S")
        fa_s = b.fall_ambig_start.strftime("%Y-%m-%d %H:%M:%S")
        fa_e = b.fall_ambig_end.strftime("%Y-%m-%d %H:%M:%S")
        invalid_clauses.append(
            f"(({naive_col} >= TIMESTAMP '{sg_s}' AND {naive_col} < TIMESTAMP '{sg_e}') "
            f"OR ({naive_col} >= TIMESTAMP '{fa_s}' AND {naive_col} < TIMESTAMP '{fa_e}'))"
        )
        edt_clauses.append(
            f"({naive_col} >= TIMESTAMP '{sg_e}' AND {naive_col} < TIMESTAMP '{fa_s}')"
        )

    invalid_cond = " OR ".join(invalid_clauses)
    edt_cond = " OR ".join(edt_clauses)

    invalid_expr = f"CASE WHEN {naive_col} IS NULL THEN FALSE WHEN {invalid_cond} THEN TRUE ELSE FALSE END"
    utc_expr = (
        f"CASE "
        f"WHEN {naive_col} IS NULL THEN NULL "
        f"WHEN {invalid_cond} THEN NULL "
        f"WHEN {edt_cond} THEN CAST({naive_col} + INTERVAL '4 hours' AS TIMESTAMPTZ) "
        f"ELSE CAST({naive_col} + INTERVAL '5 hours' AS TIMESTAMPTZ) "
        f"END"
    )
    return invalid_expr, utc_expr


def floor_utc_hour(ts: datetime) -> datetime:
    """Floor an aware datetime to UTC hour boundary."""
    utc_ts = ts.astimezone(UTC)
    return utc_ts.replace(minute=0, second=0, microsecond=0)


def format_utc_iso(ts: datetime) -> str:
    """Canonical UTC ISO-8601 string with Z suffix."""
    return ts.astimezone(UTC).isoformat().replace("+00:00", "Z")
