"""add covering indexes for analytics range scans

Revision ID: 0002_analytics_covering_index
Revises: 0001_initial_schema
Create Date: 2026-12-22 23:12:00
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0002_analytics_covering_index"
down_revision: str | None = "0001_initial_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_index("ix_metric_events_name_recorded_at", table_name="metric_events")
    op.drop_index("ix_metric_events_source_name_recorded_at", table_name="metric_events")

    op.create_index(
        "ix_metric_events_name_recorded_value",
        "metric_events",
        ["metric_name", "recorded_at", "value"],
    )
    op.create_index(
        "ix_metric_events_source_name_recorded_value",
        "metric_events",
        ["source", "metric_name", "recorded_at", "value"],
    )


def downgrade() -> None:
    op.drop_index("ix_metric_events_source_name_recorded_value", table_name="metric_events")
    op.drop_index("ix_metric_events_name_recorded_value", table_name="metric_events")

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
