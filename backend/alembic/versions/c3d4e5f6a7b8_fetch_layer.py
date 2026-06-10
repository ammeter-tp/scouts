"""Fetch Layer — crawl_runs, fetch_requests, fetch_results, raw_artifacts

Revision ID: c3d4e5f6a7b8
Revises: b2c3d4e5f6a7
Create Date: 2026-03-23

New tables:
  crawl_runs        — operational batch record linking discovery execution to fetch ops
  fetch_requests    — materialized work items (one per URL to fetch)
  fetch_results     — outcome of each fetch execution attempt (one per retry)
  raw_artifacts     — metadata references to stored response bodies

Design notes:
- fetch_results are append-only per fetch_request; multiple rows per request on retry.
- raw_artifacts references content stored outside DB (filesystem / S3).
  size_bytes and checksum are stored in DB for integrity checks.
- dedupe_key on fetch_requests enables fast duplicate detection within a crawl_run.
- ix_fetch_requests_crawl_run_status supports progress queries.
- ix_fetch_requests_domain enables future domain-level rate limiting queries.
- uq_raw_artifact_fetch_result ensures one artifact per successful fetch result.
"""
from __future__ import annotations

from typing import Union

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "c3d4e5f6a7b8"
down_revision: Union[str, None] = "b2c3d4e5f6a7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── crawl_runs ────────────────────────────────────────────────────────────
    op.create_table(
        "crawl_runs",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            primary_key=True,
        ),
        sa.Column(
            "discovery_job_id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            sa.ForeignKey("discovery_jobs.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "discovery_job_source_id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            sa.ForeignKey("discovery_job_sources.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("source_id", sa.String(100), nullable=False),
        sa.Column("run_type", sa.String(50), nullable=False, server_default="search"),
        sa.Column("status", sa.String(50), nullable=False, server_default="pending"),
        sa.Column("total_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("completed_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "metadata_json",
            sa.Text(),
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
    )
    op.create_index("ix_crawl_runs_discovery_job_id", "crawl_runs", ["discovery_job_id"])
    op.create_index(
        "ix_crawl_runs_discovery_job_source_id",
        "crawl_runs",
        ["discovery_job_source_id"],
    )
    op.create_index("ix_crawl_runs_source_id", "crawl_runs", ["source_id"])
    op.create_index("ix_crawl_runs_status", "crawl_runs", ["status"])
    op.create_index("ix_crawl_runs_updated_at", "crawl_runs", ["updated_at"])

    # ── fetch_requests ────────────────────────────────────────────────────────
    op.create_table(
        "fetch_requests",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            primary_key=True,
        ),
        sa.Column(
            "crawl_run_id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            sa.ForeignKey("crawl_runs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("source_id", sa.String(100), nullable=False),
        sa.Column("url", sa.String(2000), nullable=False),
        sa.Column("domain", sa.String(255), nullable=True),
        sa.Column("request_type", sa.String(50), nullable=False, server_default="search"),
        sa.Column("method", sa.String(10), nullable=False, server_default="GET"),
        sa.Column("headers_profile", sa.String(100), nullable=True),
        sa.Column("requires_browser", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="5"),
        sa.Column("status", sa.String(50), nullable=False, server_default="pending"),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_retries", sa.Integer(), nullable=False, server_default="3"),
        sa.Column("dedupe_key", sa.String(255), nullable=True),
        sa.Column(
            "metadata_json",
            sa.Text(),
            nullable=False,
            server_default="{}",
        ),
        sa.Column("celery_task_id", sa.String(64), nullable=True),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index("ix_fetch_requests_crawl_run_id", "fetch_requests", ["crawl_run_id"])
    op.create_index("ix_fetch_requests_source_id", "fetch_requests", ["source_id"])
    op.create_index("ix_fetch_requests_status", "fetch_requests", ["status"])
    op.create_index("ix_fetch_requests_domain", "fetch_requests", ["domain"])
    op.create_index("ix_fetch_requests_dedupe_key", "fetch_requests", ["dedupe_key"])
    # Composite: efficient progress queries per crawl run
    op.create_index(
        "ix_fetch_requests_crawl_run_status",
        "fetch_requests",
        ["crawl_run_id", "status"],
    )

    # ── fetch_results ─────────────────────────────────────────────────────────
    op.create_table(
        "fetch_results",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            primary_key=True,
        ),
        sa.Column(
            "fetch_request_id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            sa.ForeignKey("fetch_requests.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("success", sa.Boolean(), nullable=False),
        sa.Column("latency_ms", sa.Integer(), nullable=True),
        sa.Column("content_type", sa.String(255), nullable=True),
        sa.Column("body_size", sa.Integer(), nullable=True),
        sa.Column("blocked", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("error_type", sa.String(50), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("attempt", sa.Integer(), nullable=False, server_default="1"),
        sa.Column(
            "fetched_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_fetch_results_fetch_request_id", "fetch_results", ["fetch_request_id"]
    )
    op.create_index("ix_fetch_results_fetched_at", "fetch_results", ["fetched_at"])
    op.create_index("ix_fetch_results_success", "fetch_results", ["success"])

    # ── raw_artifacts ─────────────────────────────────────────────────────────
    op.create_table(
        "raw_artifacts",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            primary_key=True,
        ),
        sa.Column(
            "fetch_result_id",
            postgresql.UUID(as_uuid=True) if _is_postgres() else sa.String(36),
            sa.ForeignKey("fetch_results.id", ondelete="CASCADE"),
            nullable=False,
            unique=True,    # one artifact per result, enforced at DB level
        ),
        sa.Column("source_id", sa.String(100), nullable=False),
        sa.Column("artifact_type", sa.String(50), nullable=False, server_default="other"),
        sa.Column("storage_backend", sa.String(50), nullable=False),
        sa.Column("storage_path", sa.String(1000), nullable=False),
        sa.Column("checksum", sa.String(64), nullable=True),
        sa.Column("content_type", sa.String(255), nullable=True),
        sa.Column("size_bytes", sa.Integer(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_raw_artifacts_fetch_result_id", "raw_artifacts", ["fetch_result_id"]
    )
    op.create_index("ix_raw_artifacts_source_id", "raw_artifacts", ["source_id"])
    op.create_index(
        "ix_raw_artifacts_storage_path", "raw_artifacts", ["storage_path"]
    )


def downgrade() -> None:
    op.drop_table("raw_artifacts")
    op.drop_table("fetch_results")
    op.drop_table("fetch_requests")
    op.drop_table("crawl_runs")


# ── Dialect helper ────────────────────────────────────────────────────────────


def _is_postgres() -> bool:
    """Return True when running against PostgreSQL (not SQLite for tests)."""
    try:
        bind = op.get_bind()
        return bind.dialect.name == "postgresql"
    except Exception:
        return False
