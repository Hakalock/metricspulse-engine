from datetime import UTC, datetime
from typing import Any

from sqlalchemy import JSON, BigInteger, DateTime, Double, ForeignKey, Index, Integer, String
from sqlalchemy.dialects.mysql import DATETIME as MYSQL_DATETIME
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base

# MySQL DATETIME omits fractional seconds unless fsp is specified.
UTCDateTime = MYSQL_DATETIME(fsp=6).with_variant(DateTime(), "sqlite")


def _utc_now_naive() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


class IngestionBatch(Base):
    __tablename__ = "ingestion_batches"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    batch_id: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    source: Mapped[str | None] = mapped_column(String(100), nullable=True)
    received_count: Mapped[int] = mapped_column(Integer, nullable=False)
    inserted_count: Mapped[int] = mapped_column(Integer, nullable=False)
    duplicate_count: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime,
        nullable=False,
        default=_utc_now_naive,
    )


class MetricEvent(Base):
    __tablename__ = "metric_events"
    __table_args__ = (
        Index("ix_metric_events_batch_id", "batch_id"),
        Index(
            "ix_metric_events_name_recorded_value",
            "metric_name",
            "recorded_at",
            "value",
        ),
        Index(
            "ix_metric_events_source_name_recorded_value",
            "source",
            "metric_name",
            "recorded_at",
            "value",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    batch_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("ingestion_batches.batch_id", ondelete="RESTRICT"),
        nullable=False,
    )
    source: Mapped[str] = mapped_column(String(100), nullable=False)
    metric_name: Mapped[str] = mapped_column(String(120), nullable=False)
    value: Mapped[float] = mapped_column(Double, nullable=False)
    unit: Mapped[str | None] = mapped_column(String(32), nullable=True)
    tags: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    recorded_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        UTCDateTime,
        nullable=False,
        default=_utc_now_naive,
    )
