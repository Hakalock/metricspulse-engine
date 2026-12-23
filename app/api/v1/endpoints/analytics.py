from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db_session
from app.schemas.analytics import (
    AnomalyDetectionResponse,
    SummaryStatsResponse,
    WindowedAnalyticsResponse,
)
from app.services.analytics_service import AnalyticsService, NoMetricDataError

router = APIRouter(prefix="/analytics", tags=["analytics"])


def _validate_time_range(start_time: datetime | None, end_time: datetime | None) -> None:
    if start_time is not None and end_time is not None and start_time > end_time:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="start_time must be earlier than or equal to end_time",
        )


@router.get("/summary", response_model=SummaryStatsResponse)
async def get_metric_summary(
    metric_name: str = Query(min_length=1, max_length=120),
    source: str | None = Query(default=None, min_length=1, max_length=100),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
    moving_average_window: int | None = Query(default=None, ge=2, le=10000),
    limit: int = Query(default=100_000, ge=1, le=500_000),
    session: AsyncSession = Depends(get_db_session),
) -> SummaryStatsResponse:
    _validate_time_range(start_time, end_time)
    service = AnalyticsService(session)
    try:
        return await service.get_summary(
            metric_name=metric_name,
            source=source,
            start_time=start_time,
            end_time=end_time,
            moving_average_window=moving_average_window,
            limit=limit,
        )
    except NoMetricDataError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@router.get("/windows", response_model=WindowedAnalyticsResponse)
async def get_windowed_analytics(
    metric_name: str = Query(min_length=1, max_length=120),
    bucket_seconds: int = Query(default=300, ge=1, le=86_400),
    source: str | None = Query(default=None, min_length=1, max_length=100),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
    limit: int = Query(default=100_000, ge=1, le=500_000),
    session: AsyncSession = Depends(get_db_session),
) -> WindowedAnalyticsResponse:
    _validate_time_range(start_time, end_time)
    service = AnalyticsService(session)
    try:
        return await service.get_windowed_aggregations(
            metric_name=metric_name,
            bucket_seconds=bucket_seconds,
            source=source,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
        )
    except NoMetricDataError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@router.get("/anomalies", response_model=AnomalyDetectionResponse)
async def get_metric_anomalies(
    metric_name: str = Query(min_length=1, max_length=120),
    method: Literal["zscore", "iqr", "both"] = Query(default="zscore"),
    zscore_threshold: float = Query(default=3.0, gt=0.0, le=20.0),
    iqr_multiplier: float = Query(default=1.5, gt=0.0, le=20.0),
    source: str | None = Query(default=None, min_length=1, max_length=100),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
    limit: int = Query(default=100_000, ge=1, le=500_000),
    session: AsyncSession = Depends(get_db_session),
) -> AnomalyDetectionResponse:
    _validate_time_range(start_time, end_time)
    service = AnalyticsService(session)
    try:
        return await service.detect_metric_anomalies(
            metric_name=metric_name,
            method=method,
            zscore_threshold=zscore_threshold,
            iqr_multiplier=iqr_multiplier,
            source=source,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
        )
    except NoMetricDataError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
