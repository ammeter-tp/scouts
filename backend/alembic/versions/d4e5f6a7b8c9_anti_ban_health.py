"""Anti-Ban Foundation — source_health_stats

Revision ID: d4e5f6a7b8c9
Revises: c3d4e5f6a7b8
Create Date: 2026-03-23

New tables:
  source_health_stats — per-source and per-domain operational health tracking.

Design notes:
- One row per (source_id, domain) where domain=NULL means source-level aggregation.
- Unique constraint: COALESCE(domain, '') on (source_id) to handle NULL sentinel.
- cooldown_until indexed for fast "which sources are in cooldown?" queries.
- health_status indexed for dashboard / source-governance queries.
- Counters are cumulative within window_start..now.
  Phase 3: add window reset logic + time-series table for historical trending.
- avg_latency_ms uses EMA (exponential moving average) updated by SourceHealthService.
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


# ── Revision identifiers ──────────────────────────────────────────────────────

revision = "d4e5f6a7b8c9"
down_revision = "c3d4e5f6a7b8"
branch_labels = None
depends_on = None


# ── Dialect helper ────────────────────────────────────────────────────────────


def _is_postgres() -> bool:
    return op.get_context().dialect.name == "postgresql"


def _uuid_col(name: str, **kwargs) -> sa.Column:
    """UUID primary key (PostgreSQL native UUID or VARCHAR(36) for SQLite)."""
    if _is_postgres():
        return sa.Column(name, postgresql.UUID(as_uuid=True), **kwargs)
    return sa.Column(name, sa.String(36), **kwargs)


# ── Upgrade ───────────────────────────────────────────────────────────────────


def upgrade() -> None:
    op.create_table(
        "source_health_stats",

        # ── Identity ──────────────────────────────────────────────────────────
        _uuid_col("id", primary_key=True),
        sa.Column("source_id", sa.String(100), nullable=False),
        sa.Column("domain", sa.String(255), nullable=True),

        # ── Observation window ────────────────────────────────────────────────
        sa.Column("window_start", sa.DateTime(timezone=True), nullable=True),
        sa.Column("window_end", sa.DateTime(timezone=True), nullable=True),

        # ── Counters ──────────────────────────────────────────────────────────
        sa.Column(
            "total_requests", sa.Integer, nullable=False,
            server_default="0",
        ),
        sa.Column(
            "successful_requests", sa.Integer, nullable=False,
            server_default="0",
        ),
        sa.Column(
            "failed_requests", sa.Integer, nullable=False,
            server_default="0",
        ),
        sa.Column(
            "blocked_requests", sa.Integer, nullable=False,
            server_default="0",
        ),
        sa.Column(
            "timeout_requests", sa.Integer, nullable=False,
            server_default="0",
        ),
        sa.Column(
            "parse_failures", sa.Integer, nullable=False,
            server_default="0",
        ),

        # ── Latency EMA ───────────────────────────────────────────────────────
        sa.Column("avg_latency_ms", sa.Float, nullable=True),

        # ── Health state ──────────────────────────────────────────────────────
        sa.Column(
            "health_status", sa.String(50), nullable=False,
            server_default="healthy",
        ),
        sa.Column("cooldown_until", sa.DateTime(timezone=True), nullable=True),

        # ── Audit timestamps ──────────────────────────────────────────────────
        sa.Column("last_success_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_failure_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_blocked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )

    # ── Indexes ───────────────────────────────────────────────────────────────

    op.create_index(
        "ix_source_health_source_id",
        "source_health_stats",
        ["source_id"],
    )
    op.create_index(
        "ix_source_health_domain",
        "source_health_stats",
        ["domain"],
    )
    op.create_index(
        "ix_source_health_status",
        "source_health_stats",
        ["health_status"],
    )
    op.create_index(
        "ix_source_health_cooldown_until",
        "source_health_stats",
        ["cooldown_until"],
    )

    # ── Unique constraint — handle NULL domain ────────────────────────────────
    # PostgreSQL: use functional index on COALESCE(domain, '')
    # SQLite: simple unique on (source_id, domain) — NULLs not equal, but
    #         SourceHealthService always uses empty string sentinel via query.
    if _is_postgres():
        op.execute(
            """
            CREATE UNIQUE INDEX uq_source_health_source_domain
            ON source_health_stats (source_id, COALESCE(domain, ''))
            """
        )
    else:
        # SQLite fallback: rely on service-level deduplication
        op.create_index(
            "uq_source_health_source_domain",
            "source_health_stats",
            ["source_id", "domain"],
            unique=True,
        )


# ── Downgrade ─────────────────────────────────────────────────────────────────


def downgrade() -> None:
    op.drop_index("uq_source_health_source_domain", table_name="source_health_stats")
    op.drop_index("ix_source_health_cooldown_until", table_name="source_health_stats")
    op.drop_index("ix_source_health_status", table_name="source_health_stats")
    op.drop_index("ix_source_health_domain", table_name="source_health_stats")
    op.drop_index("ix_source_health_source_id", table_name="source_health_stats")
    op.drop_table("source_health_stats")
