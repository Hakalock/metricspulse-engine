import logging
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import check_database_health, get_db_session
from app.schemas.health import HealthResponse

logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def health_check(
    response: Response,
    session: AsyncSession = Depends(get_db_session),
) -> HealthResponse:
    try:
        db_ok = await check_database_health(session)
    except Exception:
        logger.exception("Database health check failed")
        db_ok = False

    if not db_ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return HealthResponse(
            status="degraded",
            database="down",
            timestamp=datetime.now(UTC),
        )

    return HealthResponse(
        status="ok",
        database="up",
        timestamp=datetime.now(UTC),
    )
