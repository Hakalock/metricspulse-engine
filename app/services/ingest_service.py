import math
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.repositories.metric_repository import MetricRepository
from app.schemas.ingest import (
    BatchIngestRequest,
    BatchIngestResponse,
    BatchSummaryResponse,
    MetricEventOut,
    PaginatedEventsResponse,
)


class BatchSizeLimitError(ValueError):
    def __init__(self, actual: int, maximum: int) -> None:
        self.actual = actual
        self.maximum = maximum
        super().__init__(f"Batch size {actual} exceeds maximum allowed ({maximum})")


def _to_naive_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(UTC).replace(tzinfo=None)


class IngestService:
    def __init__(
        self,
        session: AsyncSession,
        settings: Settings | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.repository = MetricRepository(session)

    async def ingest_batch(self, payload: BatchIngestRequest) -> BatchIngestResponse:
        received_count = len(payload.events)
        if received_count > self.settings.max_batch_size:
            raise BatchSizeLimitError(received_count, self.settings.max_batch_size)

        started = time.perf_counter()
        batch_id = payload.batch_id or uuid.uuid4().hex
        ingested_at = datetime.now(UTC).replace(tzinfo=None)

        # Deduplicate inside the payload first to avoid sending redundant rows to MySQL.
        unique_rows: list[dict[str, Any]] = []
        seen_event_ids: set[str] = set()
        for event in payload.events:
            if event.event_id in seen_event_ids:
                continue
            seen_event_ids.add(event.event_id)
            unique_rows.append(
                {
                    "event_id": event.event_id,
                    "batch_id": batch_id,
                    "source": event.source,
                    "metric_name": event.metric_name,
                    "value": event.value,
                    "unit": event.unit,
                    "tags": event.tags,
                    "recorded_at": event.recorded_at.astimezone(UTC).replace(tzinfo=None),
                    "ingested_at": ingested_at,
                }
            )

        write_result = await self.repository.insert_batch_idempotent(
            batch_id=batch_id,
            source=payload.source,
            rows=unique_rows,
            received_count=received_count,
            chunk_size=self.settings.db_insert_chunk_size,
        )
        duration_ms = round((time.perf_counter() - started) * 1000, 3)

        return BatchIngestResponse(
            batch_id=write_result.batch.batch_id,
            received_count=write_result.batch.received_count,
            inserted_count=write_result.batch.inserted_count,
            duplicate_count=write_result.batch.duplicate_count,
            replayed=write_result.replayed,
            duration_ms=duration_ms,
        )

    async def get_batch_summary(self, batch_id: str) -> BatchSummaryResponse | None:
        batch = await self.repository.get_batch_by_id(batch_id)
        if batch is None:
            return None
        return BatchSummaryResponse.model_validate(batch)

    async def list_events(
        self,
        *,
        metric_name: str | None = None,
        source: str | None = None,
        batch_id: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        page: int = 1,
        page_size: int = 50,
    ) -> PaginatedEventsResponse:
        offset = (page - 1) * page_size
        rows, total = await self.repository.list_events(
            metric_name=metric_name,
            source=source,
            batch_id=batch_id,
            start_time=_to_naive_utc(start_time),
            end_time=_to_naive_utc(end_time),
            limit=page_size,
            offset=offset,
        )
        total_pages = math.ceil(total / page_size) if total > 0 else 0
        return PaginatedEventsResponse(
            items=[MetricEventOut.model_validate(row) for row in rows],
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )
