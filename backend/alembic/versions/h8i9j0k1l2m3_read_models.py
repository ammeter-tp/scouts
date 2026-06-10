"""Read Models & Speed Layer — company_read_models denormalized serving table

Revision ID: h8i9j0k1l2m3
Revises: g7h8i9j0k1l2
Create Date: 2026-03-23

New tables:
  company_read_models   — denormalized serving projection for fast product search

Purpose:
  This table is a derived projection from canonical company data.
  It is the primary target for GET /companies and POST /search/database queries.
  It is NOT the system of record — canonical `companies` table is.

Fields:
  company_id           — logical PK (mirrors companies.id, no FK constraint)
  display_name         — companies.name
  normalized_name      — lowercase name for sorting
  domain               — companies.domain
  website              — companies.website
  description          — companies.description
  location             — city + country
  country              — companies.country
  industry             — companies.industry
  employee_range       — companies.company_size
  score                — company_scores.score
  score_updated_at     — when score was last set
  has_verified_email   — verification_summaries.has_verified_email
  verified_email_count — verification_summaries.verified_email_count
  has_verified_phone   — verification_summaries.has_verified_phone
  verified_phone_count — verification_summaries.verified_phone_count
  has_valid_social     — verification_summaries.has_valid_social
  social_count         — verification_summaries.verified_social_count
  verification_score   — verification_summaries.verification_score
  signals_count        — count(signals)
  signal_flags_json    — JSON array of signal keys
  source_count         — count(discovery_job_results)
  last_discovered_at   — max(discovery_job_results.created_at)
  last_enriched_at     — company_analyses.created_at
  last_verified_at     — verification_summaries.last_verified_at
  search_text          — concatenated searchable text for ILIKE
  updated_at           — when this row was last projected

Indexes:
  company_id (PK)
  display_name
  normalized_name
  domain
  country
  industry
  score
  has_verified_email
  has_verified_phone
  updated_at
  (country, industry) composite
  (score, has_verified_email) composite

Note: No FK constraint on company_id to companies.id to allow projection
rebuilds without worrying about cascade order.
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

# ── Revision identifiers ──────────────────────────────────────────────────────

revision = "h8i9j0k1l2m3"
down_revision = "g7h8i9j0k1l2"
branch_labels = None
depends_on = None


# ── upgrade ───────────────────────────────────────────────────────────────────


def upgrade() -> None:
    op.create_table(
        "company_read_models",
        # Identity — logical FK, no constraint
        sa.Column("company_id", sa.Integer, primary_key=True, autoincrement=False),

        # Canonical company fields
        sa.Column("display_name", sa.String(255), nullable=True),
        sa.Column("normalized_name", sa.String(255), nullable=True),
        sa.Column("domain", sa.String(255), nullable=True),
        sa.Column("website", sa.String(500), nullable=True),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column("location", sa.String(255), nullable=True),
        sa.Column("country", sa.String(100), nullable=True),
        sa.Column("industry", sa.String(255), nullable=True),
        sa.Column("employee_range", sa.String(100), nullable=True),

        # Score
        sa.Column("score", sa.Integer, nullable=True),
        sa.Column("score_updated_at", sa.DateTime(timezone=True), nullable=True),

        # Verification summary
        sa.Column(
            "has_verified_email",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "verified_email_count",
            sa.Integer,
            nullable=False,
            server_default="0",
        ),
        sa.Column(
            "has_verified_phone",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "verified_phone_count",
            sa.Integer,
            nullable=False,
            server_default="0",
        ),
        sa.Column(
            "has_valid_social",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("social_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("verification_score", sa.Float, nullable=True),

        # Signal summary
        sa.Column("signals_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("signal_flags_json", sa.Text, nullable=True),

        # Discovery summary
        sa.Column("source_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("last_discovered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_enriched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_verified_at", sa.DateTime(timezone=True), nullable=True),

        # Search
        sa.Column("search_text", sa.Text, nullable=True),

        # Projection timestamp
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )

    # ── Single-column indexes ──────────────────────────────────────────────────
    op.create_index("ix_crm_display_name", "company_read_models", ["display_name"])
    op.create_index("ix_crm_normalized_name", "company_read_models", ["normalized_name"])
    op.create_index("ix_crm_domain", "company_read_models", ["domain"])
    op.create_index("ix_crm_country", "company_read_models", ["country"])
    op.create_index("ix_crm_industry", "company_read_models", ["industry"])
    op.create_index("ix_crm_score", "company_read_models", ["score"])
    op.create_index("ix_crm_has_verified_email", "company_read_models", ["has_verified_email"])
    op.create_index("ix_crm_has_verified_phone", "company_read_models", ["has_verified_phone"])
    op.create_index("ix_crm_updated_at", "company_read_models", ["updated_at"])

    # ── Composite indexes ──────────────────────────────────────────────────────
    op.create_index(
        "ix_crm_country_industry", "company_read_models", ["country", "industry"]
    )
    op.create_index(
        "ix_crm_score_verified_email",
        "company_read_models",
        ["score", "has_verified_email"],
    )


# ── downgrade ─────────────────────────────────────────────────────────────────


def downgrade() -> None:
    op.drop_index("ix_crm_score_verified_email", table_name="company_read_models")
    op.drop_index("ix_crm_country_industry", table_name="company_read_models")
    op.drop_index("ix_crm_updated_at", table_name="company_read_models")
    op.drop_index("ix_crm_has_verified_phone", table_name="company_read_models")
    op.drop_index("ix_crm_has_verified_email", table_name="company_read_models")
    op.drop_index("ix_crm_score", table_name="company_read_models")
    op.drop_index("ix_crm_industry", table_name="company_read_models")
    op.drop_index("ix_crm_country", table_name="company_read_models")
    op.drop_index("ix_crm_domain", table_name="company_read_models")
    op.drop_index("ix_crm_normalized_name", table_name="company_read_models")
    op.drop_index("ix_crm_display_name", table_name="company_read_models")
    op.drop_table("company_read_models")
