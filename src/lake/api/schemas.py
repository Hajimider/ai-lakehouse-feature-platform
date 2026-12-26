"""Strict Pydantic v2 request/response contracts for Online Feature & Metadata APIs."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator

from lake.contracts import ZONE_MAX, ZONE_MIN


class OnlineFeatureRequestItem(BaseModel):
    request_id: str = Field(..., min_length=1, max_length=128)
    pu_location_id: int = Field(..., ge=ZONE_MIN, le=ZONE_MAX)
    event_ts: datetime

    @field_validator("event_ts")
    @classmethod
    def require_tz_aware(cls, v: datetime) -> datetime:
        if v.tzinfo is None or v.utcoffset() is None:
            raise ValueError("event_ts must include a timezone offset (e.g., Z or -05:00)")
        return v


class OnlineFeatureResponseItem(BaseModel):
    request_id: str
    pu_location_id: int
    event_ts: str
    snapshot_id: str
    as_of_ts: str
    freshness_sec: float
    hit: bool
    partial_window: bool | None
    partial_windows: dict[str, bool] | None
    data_origin_ts: str | None
    features: dict[str, int | float | None] | None


class OnlineFeatureBatchResponse(BaseModel):
    snapshot_id: str
    count: int
    items: list[OnlineFeatureResponseItem]


class HealthResponse(BaseModel):
    status: str
    ready: bool
    backend: str
    db_ok: bool
    manifest_readable: bool
    mode: str | None
    current_snapshot: str | None
    generation: int | None


class SnapshotPageResponse(BaseModel):
    items: list[dict[str, Any]]
    next_cursor: str | None
