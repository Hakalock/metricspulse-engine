import math
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


class MetricEventIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_id: str = Field(min_length=1, max_length=64)
    source: str = Field(min_length=1, max_length=100)
    metric_name: str = Field(min_length=1, max_length=120)
    value: float = Field(allow_inf_nan=False)
    unit: str | None = Field(default=None, max_length=32)
    tags: dict[str, str | int | float | bool] | None = None
    recorded_at: datetime

    @field_validator("value")
    @classmethod
    def validate_finite_value(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("value must be a finite number")
        return v

    @field_validator("tags")
    @classmethod
    def validate_tags_size(
        cls,
        v: dict[str, str | int | float | bool] | None,
    ) -> dict[str, str | int | float | bool] | None:
        if v is not None and len(v) > 20:
            raise ValueError("tags cannot contain more than 20 entries")
        return v

    @field_validator("recorded_at")
    @classmethod
    def normalize_recorded_at(cls, v: datetime) -> datetime:
        return _ensure_utc(v)


class BatchIngestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    batch_id: str | None = Field(default=None, min_length=1, max_length=64)
    source: str | None = Field(default=None, min_length=1, max_length=100)
    events: list[MetricEventIn] = Field(min_length=1)


class BatchIngestResponse(BaseModel):
    batch_id: str
    received_count: int
    inserted_count: int
    duplicate_count: int
    replayed: bool
    duration_ms: float


class BatchSummaryResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    batch_id: str
    source: str | None
    received_count: int
    inserted_count: int
    duplicate_count: int
    created_at: datetime

    @field_validator("created_at")
    @classmethod
    def mark_created_at_utc(cls, v: datetime) -> datetime:
        return _ensure_utc(v)


class MetricEventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_id: str
    batch_id: str
    source: str
    metric_name: str
    value: float
    unit: str | None
    tags: dict[str, Any] | None
    recorded_at: datetime
    ingested_at: datetime

    @field_validator("recorded_at", "ingested_at")
    @classmethod
    def mark_timestamps_utc(cls, v: datetime) -> datetime:
        return _ensure_utc(v)


class PaginatedEventsResponse(BaseModel):
    items: list[MetricEventOut]
    total: int
    page: int
    page_size: int
    total_pages: int
