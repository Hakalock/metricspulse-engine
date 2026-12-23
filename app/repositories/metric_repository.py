from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import Select, func, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.metric import IngestionBatch, MetricEvent


@dataclass(frozen=True, slots=True)
class BatchWriteResult:
    batch: IngestionBatch
    replayed: bool


class MetricRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_batch_by_id(self, batch_id: str) -> IngestionBatch | None:
        stmt = select(IngestionBatch).where(IngestionBatch.batch_id == batch_id)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def insert_batch_idempotent(
        self,
        *,
        batch_id: str,
        source: str | None,
        rows: list[dict[str, Any]],
        received_count: int,
        chunk_size: int = 1000,
    ) -> BatchWriteResult:
        existing = await self.get_batch_by_id(batch_id)
        if existing is not None:
            return BatchWriteResult(batch=existing, replayed=True)

        batch = IngestionBatch(
            batch_id=batch_id,
            source=source,
            received_count=received_count,
            inserted_count=0,
            duplicate_count=0,
        )
        self.session.add(batch)

        try:
            await self.session.flush()
        except IntegrityError:
            await self.session.rollback()
            concurrent_batch = await self.get_batch_by_id(batch_id)
            if concurrent_batch is not None:
                return BatchWriteResult(batch=concurrent_batch, replayed=True)
            raise

        inserted_total = 0
        for offset in range(0, len(rows), chunk_size):
            chunk = rows[offset : offset + chunk_size]
            # INSERT IGNORE skips existing event_id rows without aborting the batch.
            stmt = mysql_insert(MetricEvent).prefix_with("IGNORE").values(chunk)
            result = await self.session.execute(stmt)
            inserted_total += max(result.rowcount or 0, 0)

        batch.inserted_count = inserted_total
        batch.duplicate_count = max(received_count - inserted_total, 0)
        await self.session.commit()
        await self.session.refresh(batch)
        return BatchWriteResult(batch=batch, replayed=False)

    async def list_events(
        self,
        *,
        metric_name: str | None = None,
        source: str | None = None,
        batch_id: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[MetricEvent], int]:
        base_stmt = self._apply_filters(
            select(MetricEvent),
            metric_name=metric_name,
            source=source,
            batch_id=batch_id,
            start_time=start_time,
            end_time=end_time,
        )

        count_stmt = select(func.count()).select_from(base_stmt.subquery())
        total = int((await self.session.execute(count_stmt)).scalar_one())

        items_stmt = (
            base_stmt.order_by(MetricEvent.recorded_at.desc(), MetricEvent.id.desc())
            .limit(limit)
            .offset(offset)
        )
        items = list((await self.session.execute(items_stmt)).scalars().all())
        return items, total

    async def fetch_metric_series(
        self,
        *,
        metric_name: str,
        source: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int | None = None,
    ) -> list[tuple[datetime, float]]:
        stmt = self._apply_filters(
            select(MetricEvent.recorded_at, MetricEvent.value),
            metric_name=metric_name,
            source=source,
            start_time=start_time,
            end_time=end_time,
        ).order_by(MetricEvent.recorded_at.asc())

        if limit is not None:
            stmt = stmt.limit(limit)

        rows = (await self.session.execute(stmt)).all()
        return [(row[0], float(row[1])) for row in rows]

    async def fetch_metric_events_for_anomalies(
        self,
        *,
        metric_name: str,
        source: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int | None = None,
    ) -> list[tuple[str, datetime, float]]:
        stmt = self._apply_filters(
            select(MetricEvent.event_id, MetricEvent.recorded_at, MetricEvent.value),
            metric_name=metric_name,
            source=source,
            start_time=start_time,
            end_time=end_time,
        ).order_by(MetricEvent.recorded_at.asc())

        if limit is not None:
            stmt = stmt.limit(limit)

        rows = (await self.session.execute(stmt)).all()
        return [(row[0], row[1], float(row[2])) for row in rows]

    @staticmethod
    def _apply_filters(
        stmt: Select[Any],
        *,
        metric_name: str | None = None,
        source: str | None = None,
        batch_id: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> Select[Any]:
        if metric_name is not None:
            stmt = stmt.where(MetricEvent.metric_name == metric_name)
        if source is not None:
            stmt = stmt.where(MetricEvent.source == source)
        if batch_id is not None:
            stmt = stmt.where(MetricEvent.batch_id == batch_id)
        if start_time is not None:
            stmt = stmt.where(MetricEvent.recorded_at >= start_time)
        if end_time is not None:
            stmt = stmt.where(MetricEvent.recorded_at <= end_time)
        return stmt
