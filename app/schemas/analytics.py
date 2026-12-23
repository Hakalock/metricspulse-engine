from datetime import datetime
from typing import Literal

from pydantic import BaseModel


class SummaryStatsResponse(BaseModel):
    metric_name: str
    source: str | None
    count: int
    mean: float
    std: float
    min: float
    max: float
    p50: float
    p95: float
    p99: float
    moving_average_window: int | None = None
    moving_average_latest: float | None = None
    offloaded: bool
    compute_ms: float


class WindowBucketOut(BaseModel):
    bucket_start: datetime
    count: int
    mean: float
    min: float
    max: float
    p50: float
    p95: float
    p99: float


class WindowedAnalyticsResponse(BaseModel):
    metric_name: str
    source: str | None
    bucket_seconds: int
    total_points: int
    buckets: list[WindowBucketOut]
    offloaded: bool
    compute_ms: float


class AnomalyPointOut(BaseModel):
    event_id: str
    recorded_at: datetime
    value: float
    zscore: float | None
    iqr_distance: float | None
    detected_by: list[str]


class AnomalyDetectionResponse(BaseModel):
    metric_name: str
    source: str | None
    method: Literal["zscore", "iqr", "both"]
    total_points: int
    anomaly_count: int
    anomaly_rate: float
    mean: float
    std: float
    q1: float
    q3: float
    iqr: float
    lower_fence: float
    upper_fence: float
    anomalies: list[AnomalyPointOut]
    offloaded: bool
    compute_ms: float
