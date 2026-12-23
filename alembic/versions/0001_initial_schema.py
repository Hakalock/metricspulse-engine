"""initial schema

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-22 23:05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision: str = "0001_initial_schema"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "ingestion_batches",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("batch_id", sa.String(length=64), nullable=False),
        sa.Column("source", sa.String(length=100), nullable=True),
        sa.Column("received_count", sa.Integer(), nullable=False),
        sa.Column("inserted_count", sa.Integer(), nullable=False),
        sa.Column("duplicate_count", sa.Integer(), nullable=False),
        sa.Column("created_at", mysql.DATETIME(fsp=6), nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_ingestion_batches"),
        sa.UniqueConstraint("batch_id", name="uq_ingestion_batches_batch_id"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_unicode_ci",
        mysql_engine="InnoDB",
    )

    op.create_table(
        "metric_events",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("batch_id", sa.String(length=64), nullable=False),
        sa.Column("source", sa.String(length=100), nullable=False),
        sa.Column("metric_name", sa.String(length=120), nullable=False),
        sa.Column("value", sa.Double(), nullable=False),
        sa.Column("unit", sa.String(length=32), nullable=True),
        sa.Column("tags", sa.JSON(), nullable=True),
        sa.Column("recorded_at", mysql.DATETIME(fsp=6), nullable=False),
        sa.Column("ingested_at", mysql.DATETIME(fsp=6), nullable=False),
        sa.ForeignKeyConstraint(
            ["batch_id"],
            ["ingestion_batches.batch_id"],
            name="fk_metric_events_batch_id_ingestion_batches",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_metric_events"),
        sa.UniqueConstraint("event_id", name="uq_metric_events_event_id"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_unicode_ci",
        mysql_engine="InnoDB",
    )

    op.create_index("ix_metric_events_batch_id", "metric_events", ["batch_id"])
    op.create_index(
        "ix_metric_events_name_recorded_at",
        "metric_events",
        ["metric_name", "recorded_at"],
    )
    op.create_index(
        "ix_metric_events_source_name_recorded_at",
        "metric_events",
        ["source", "metric_name", "recorded_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_metric_events_source_name_recorded_at", table_name="metric_events")
    op.drop_index("ix_metric_events_name_recorded_at", table_name="metric_events")
    op.drop_index("ix_metric_events_batch_id", table_name="metric_events")
    op.drop_table("metric_events")
    op.drop_table("ingestion_batches")
