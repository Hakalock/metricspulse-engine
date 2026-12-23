import asyncio
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import ParamSpec, TypeVar

import numpy as np
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.engine.anomalies import AnomalyMethod, AnomalyReport, detect_anomalies
from app.engine.stats import (
    SummaryStats,
    WindowAggregate,
    compute_moving_average,
    compute_summary_stats,
    compute_windowed_aggregations,
)
from app.repositories.metric_repository import MetricRepository
from app.schemas.analytics import (
    AnomalyDetectionResponse,
    AnomalyPointOut,
    SummaryStatsResponse,
    WindowBucketOut,
    WindowedAnalyticsResponse,
)

P = ParamSpec("P")
R = TypeVar("R")


class NoMetricDataError(LookupError):
    def __init__(self, metric_name: str) -> None:
        super().__init__(f"No events found for metric '{metric_name}' with the given filters")


def _to_naive_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(UTC).replace(tzinfo=None)


def _compute_summary_bundle(
    raw_values: list[float],
    moving_average_window: int | None,
) -> tuple[SummaryStats, float | None]:
    arr = np.asarray(raw_values, dtype=np.float64)
    stats = compute_summary_stats(arr)
    latest_ma: float | None = None
    if moving_average_window is not None:
        ma = compute_moving_average(arr, window=moving_average_window, full_length=True)
        latest_ma = float(ma[-1])
    return stats, latest_ma


def _compute_windows_bundle(
    rows: list[tuple[datetime, float]],
    bucket_seconds: int,
) -> list[WindowAggregate]:
    epochs = np.fromiter(
        (int(ts.replace(tzinfo=UTC).timestamp()) for ts, _ in rows),
        dtype=np.int64,
        count=len(rows),
    )
    values = np.fromiter((val for _, val in rows), dtype=np.float64, count=len(rows))
    return compute_windowed_aggregations(epochs, values, bucket_seconds=bucket_seconds)


def _compute_anomalies_bundle(
    raw_values: list[float],
    method: AnomalyMethod,
    zscore_threshold: float,
    iqr_multiplier: float,
) -> AnomalyReport:
    arr = np.asarray(raw_values, dtype=np.float64)
    return detect_anomalies(
        arr,
        method=method,
        zscore_threshold=zscore_threshold,
        iqr_multiplier=iqr_multiplier,
    )


class AnalyticsService:
    def __init__(
        self,
        session: AsyncSession,
        settings: Settings | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.repository = MetricRepository(session)

    async def _run_compute(
        self,
        sample_count: int,
        fn: Callable[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> tuple[R, bool]:
        if sample_count >= self.settings.compute_offload_threshold:
            result = await asyncio.to_thread(fn, *args, **kwargs)
            return result, True
        return fn(*args, **kwargs), False

    async def get_summary(
        self,
        *,
        metric_name: str,
        source: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        moving_average_window: int | None = None,
        limit: int = 100_000,
    ) -> SummaryStatsResponse:
        rows = await self.repository.fetch_metric_series(
            metric_name=metric_name,
            source=source,
            start_time=_to_naive_utc(start_time),
            end_time=_to_naive_utc(end_time),
            limit=limit,
        )
        if not rows:
            raise NoMetricDataError(metric_name)

        values = [val for _, val in rows]
        started = time.perf_counter()
        (stats, latest_ma), offloaded = await self._run_compute(
            len(values),
            _compute_summary_bundle,
            values,
            moving_average_window,
        )
        compute_ms = round((time.perf_counter() - started) * 1000, 3)

        return SummaryStatsResponse(
            metric_name=metric_name,
            source=source,
            count=stats.count,
            mean=stats.mean,
            std=stats.std,
            min=stats.min,
            max=stats.max,
            p50=stats.p50,
            p95=stats.p95,
            p99=stats.p99,
            moving_average_window=moving_average_window,
            moving_average_latest=latest_ma,
            offloaded=offloaded,
            compute_ms=compute_ms,
        )

    async def get_windowed_aggregations(
        self,
        *,
        metric_name: str,
        bucket_seconds: int = 300,
        source: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100_000,
    ) -> WindowedAnalyticsResponse:
        rows = await self.repository.fetch_metric_series(
            metric_name=metric_name,
            source=source,
            start_time=_to_naive_utc(start_time),
            end_time=_to_naive_utc(end_time),
            limit=limit,
        )
        if not rows:
            raise NoMetricDataError(metric_name)

        started = time.perf_counter()
        windows, offloaded = await self._run_compute(
            len(rows),
            _compute_windows_bundle,
            rows,
            bucket_seconds,
        )
        compute_ms = round((time.perf_counter() - started) * 1000, 3)

        buckets = [
            WindowBucketOut(
                bucket_start=datetime.fromtimestamp(item.bucket_start_epoch, tz=UTC),
                count=item.count,
                mean=item.mean,
                min=item.min,
                max=item.max,
                p50=item.p50,
                p95=item.p95,
                p99=item.p99,
            )
            for item in windows
        ]
        return WindowedAnalyticsResponse(
            metric_name=metric_name,
            source=source,
            bucket_seconds=bucket_seconds,
            total_points=len(rows),
            buckets=buckets,
            offloaded=offloaded,
            compute_ms=compute_ms,
        )

    async def detect_metric_anomalies(
        self,
        *,
        metric_name: str,
        method: AnomalyMethod = "zscore",
        zscore_threshold: float = 3.0,
        iqr_multiplier: float = 1.5,
        source: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100_000,
    ) -> AnomalyDetectionResponse:
        rows = await self.repository.fetch_metric_events_for_anomalies(
            metric_name=metric_name,
            source=source,
            start_time=_to_naive_utc(start_time),
            end_time=_to_naive_utc(end_time),
            limit=limit,
        )
        if not rows:
            raise NoMetricDataError(metric_name)

        values = [val for _, _, val in rows]
        started = time.perf_counter()
        report, offloaded = await self._run_compute(
            len(values),
            _compute_anomalies_bundle,
            values,
            method,
            zscore_threshold,
            iqr_multiplier,
        )
        compute_ms = round((time.perf_counter() - started) * 1000, 3)

        anomalies = [
            AnomalyPointOut(
                event_id=rows[point.index][0],
                recorded_at=rows[point.index][1].replace(tzinfo=UTC),
                value=point.value,
                zscore=point.zscore,
                iqr_distance=point.iqr_distance,
                detected_by=list(point.detected_by),
            )
            for point in report.anomalies
        ]
        return AnomalyDetectionResponse(
            metric_name=metric_name,
            source=source,
            method=report.method,
            total_points=report.total_points,
            anomaly_count=report.anomaly_count,
            anomaly_rate=report.anomaly_rate,
            mean=report.mean,
            std=report.std,
            q1=report.q1,
            q3=report.q3,
            iqr=report.iqr,
            lower_fence=report.lower_fence,
            upper_fence=report.upper_fence,
            anomalies=anomalies,
            offloaded=offloaded,
            compute_ms=compute_ms,
        )
