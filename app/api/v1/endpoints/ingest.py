from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db_session
from app.schemas.ingest import (
    BatchIngestRequest,
    BatchIngestResponse,
    BatchSummaryResponse,
    PaginatedEventsResponse,
)
from app.services.ingest_service import BatchSizeLimitError, IngestService

router = APIRouter(prefix="/ingest", tags=["ingest"])


@router.post(
    "/batch",
    response_model=BatchIngestResponse,
    status_code=status.HTTP_201_CREATED,
)
async def ingest_batch(
    payload: BatchIngestRequest,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
) -> BatchIngestResponse:
    service = IngestService(session)
    try:
        result = await service.ingest_batch(payload)
    except BatchSizeLimitError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc

    if result.replayed:
        response.status_code = status.HTTP_200_OK
    return result


@router.get("/batches/{batch_id}", response_model=BatchSummaryResponse)
async def get_batch_summary(
    batch_id: str,
    session: AsyncSession = Depends(get_db_session),
) -> BatchSummaryResponse:
    service = IngestService(session)
    batch = await service.get_batch_summary(batch_id)
    if batch is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Batch '{batch_id}' not found",
        )
    return batch


@router.get("/events", response_model=PaginatedEventsResponse)
async def list_ingested_events(
    metric_name: str | None = Query(default=None, min_length=1, max_length=120),
    source: str | None = Query(default=None, min_length=1, max_length=100),
    batch_id: str | None = Query(default=None, min_length=1, max_length=64),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=500),
    session: AsyncSession = Depends(get_db_session),
) -> PaginatedEventsResponse:
    if start_time is not None and end_time is not None and start_time > end_time:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="start_time must be earlier than or equal to end_time",
        )

    service = IngestService(session)
    return await service.list_events(
        metric_name=metric_name,
        source=source,
        batch_id=batch_id,
        start_time=start_time,
        end_time=end_time,
        page=page,
        page_size=page_size,
    )
