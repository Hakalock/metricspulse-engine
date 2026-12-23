from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import get_settings
from app.core.database import get_db_session
from app.main import create_app


@pytest_asyncio.fixture
async def db_engine() -> AsyncGenerator[AsyncEngine, None]:
    settings = get_settings()
    engine = create_async_engine(
        settings.async_database_url,
        pool_pre_ping=True,
    )
    try:
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM metric_events"))
            await conn.execute(text("DELETE FROM ingestion_batches"))
    except Exception as exc:
        await engine.dispose()
        pytest.skip(f"MySQL database unavailable for integration tests: {exc}")

    yield engine

    async with engine.begin() as conn:
        await conn.execute(text("DELETE FROM metric_events"))
        await conn.execute(text("DELETE FROM ingestion_batches"))
    await engine.dispose()


@pytest_asyncio.fixture
async def api_client(db_engine: AsyncEngine) -> AsyncGenerator[httpx.AsyncClient, None]:
    session_factory = async_sessionmaker(
        bind=db_engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )

    app = create_app()

    async def override_get_db_session() -> AsyncGenerator[AsyncSession, None]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = override_get_db_session

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client
