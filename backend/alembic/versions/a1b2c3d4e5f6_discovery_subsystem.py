"""discovery_subsystem

Revision ID: a1b2c3d4e5f6
Revises: 23eb1f9fffe7
Create Date: 2026-03-23 12:00:00.000000

Creates:
  - discovery_sources
  - discovery_jobs
  - discovery_job_sources
  - discovery_job_results
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "a1b2c3d4e5f6"
down_revision: Union[str, None] = "23eb1f9fffe7"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── discovery_sources ─────────────────────────────────────────────────
    op.create_table(
        "discovery_sources",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", sa.String(length=100), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("source_type", sa.String(length=50), nullable=False),
        sa.Column("is_enabled", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column(
            "config",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default="{}",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("source_id"),
    )
    op.create_index("ix_discovery_sources_source_id", "discovery_sources", ["source_id"])

    # ── discovery_jobs ────────────────────────────────────────────────────
    op.create_table(
        "discovery_jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=50), nullable=False, server_default="pending"),
        sa.Column(
            "search_params",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="5"),
        sa.Column("total_sources", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("completed_sources", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_sources", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("result_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("normalized_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_total_results", sa.Integer(), nullable=False, server_default="100"),
        sa.Column("timeout_seconds", sa.Integer(), nullable=False, server_default="300"),
        sa.Column("trace_id", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_discovery_jobs_user_id", "discovery_jobs", ["user_id"])
    op.create_index("ix_discovery_jobs_status", "discovery_jobs", ["status"])
    op.create_index(
        "ix_discovery_jobs_status_created_at",
        "discovery_jobs",
        ["status", "created_at"],
    )

    # ── discovery_job_sources ─────────────────────────────────────────────
    op.create_table(
        "discovery_job_sources",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", sa.String(length=100), nullable=False),
        sa.Column("status", sa.String(length=50), nullable=False, server_default="pending"),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_retries", sa.Integer(), nullable=False, server_default="3"),
        sa.Column("max_results", sa.Integer(), nullable=False, server_default="20"),
        sa.Column("max_pages", sa.Integer(), nullable=False, server_default="3"),
        sa.Column("raw_result_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("normalized_result_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_code", sa.String(length=50), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("fetch_duration_ms", sa.Integer(), nullable=True),
        sa.Column("parse_duration_ms", sa.Integer(), nullable=True),
        sa.Column("celery_task_id", sa.String(length=64), nullable=True),
        sa.Column("queued_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["job_id"], ["discovery_jobs.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_discovery_job_sources_job_id", "discovery_job_sources", ["job_id"])
    op.create_index("ix_discovery_job_sources_source_id", "discovery_job_sources", ["source_id"])
    op.create_index("ix_discovery_job_sources_status", "discovery_job_sources", ["status"])
    op.create_index(
        "ix_discovery_job_sources_status_retry",
        "discovery_job_sources",
        ["status", "next_retry_at"],
    )

    # ── discovery_job_results ─────────────────────────────────────────────
    op.create_table(
        "discovery_job_results",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=True),
        sa.Column(
            "candidate_data",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column("source_id", sa.String(length=100), nullable=False),
        sa.Column("source_record_id", sa.String(length=255), nullable=True),
        sa.Column(
            "normalization_status",
            sa.String(length=50),
            nullable=False,
            server_default="pending",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["job_id"], ["discovery_jobs.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["job_source_id"], ["discovery_job_sources.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["company_id"], ["companies.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_discovery_job_results_job_id", "discovery_job_results", ["job_id"])
    op.create_index(
        "ix_discovery_job_results_job_source_id",
        "discovery_job_results",
        ["job_source_id"],
    )
    op.create_index(
        "ix_discovery_job_results_company_id",
        "discovery_job_results",
        ["company_id"],
    )
    op.create_index(
        "ix_discovery_job_results_source_id",
        "discovery_job_results",
        ["source_id"],
    )
    op.create_index(
        "ix_discovery_job_results_normalization_status",
        "discovery_job_results",
        ["normalization_status"],
    )


def downgrade() -> None:
    op.drop_table("discovery_job_results")
    op.drop_table("discovery_job_sources")
    op.drop_table("discovery_jobs")
    op.drop_table("discovery_sources")
