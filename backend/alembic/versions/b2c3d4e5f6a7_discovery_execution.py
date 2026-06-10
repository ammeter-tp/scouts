"""discovery_execution

Revision ID: b2c3d4e5f6a7
Revises: a1b2c3d4e5f6
Create Date: 2026-03-23 14:00:00.000000

Changes:
  - discovery_jobs: add active_sources INTEGER DEFAULT 0
  - discovery_job_results: add partial unique index on (job_source_id, source_record_id)
    to guard against duplicate candidate inserts from retried tasks.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "b2c3d4e5f6a7"
down_revision: Union[str, None] = "a1b2c3d4e5f6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Add active_sources counter to discovery_jobs
    op.add_column(
        "discovery_jobs",
        sa.Column(
            "active_sources",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )

    # Partial unique index: (job_source_id, source_record_id) WHERE source_record_id IS NOT NULL
    # Prevents duplicate result rows when a source task retries and produces the same candidates.
    op.create_index(
        "uq_djr_source_record",
        "discovery_job_results",
        ["job_source_id", "source_record_id"],
        unique=True,
        postgresql_where=sa.text("source_record_id IS NOT NULL"),
    )

    # Index on discovery_jobs.updated_at — used by watchdog to find stuck jobs
    op.create_index(
        "ix_discovery_jobs_updated_at",
        "discovery_jobs",
        ["updated_at"],
    )

    # Composite index for the most common query pattern: (job_id, status)
    op.create_index(
        "ix_discovery_job_sources_job_status",
        "discovery_job_sources",
        ["job_id", "status"],
    )


def downgrade() -> None:
    op.drop_index("ix_discovery_job_sources_job_status", table_name="discovery_job_sources")
    op.drop_index("ix_discovery_jobs_updated_at", table_name="discovery_jobs")
    op.drop_index("uq_djr_source_record", table_name="discovery_job_results")
    op.drop_column("discovery_jobs", "active_sources")
