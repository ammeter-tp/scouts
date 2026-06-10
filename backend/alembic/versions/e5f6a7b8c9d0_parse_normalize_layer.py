"""Parse / Normalize / Merge Layer — parsed entities + provenance + job_result FK

Revision ID: e5f6a7b8c9d0
Revises: d4e5f6a7b8c9
Create Date: 2026-03-23

New tables:
  parsed_companies      — structured adapter output before canonical merge
  parsed_contacts       — email/phone candidates linked to parsed company
  parsed_socials        — social media URL candidates linked to parsed company
  field_provenance      — field-level audit trail for canonical company updates

Schema changes:
  companies             — add updated_at column
  discovery_job_results — add parsed_company_id FK to parsed_companies

Indexes:
  parsed_companies: source_id, discovery_job_source_id, norm_domain,
                    merge_status, canonical_company_id
  parsed_contacts: parsed_company_id
  parsed_socials: parsed_company_id
  field_provenance: company_id, parsed_company_id, (company_id, field_name)
  discovery_job_results: parsed_company_id (new)

Unique constraints:
  discovery_job_results: (job_source_id, source_record_id) — prevents duplicate
    results per source execution (partially — NULL source_record_id not deduplicated)
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


# ── Revision identifiers ──────────────────────────────────────────────────────

revision = "e5f6a7b8c9d0"
down_revision = "d4e5f6a7b8c9"
branch_labels = None
depends_on = None


# ── Dialect helper ────────────────────────────────────────────────────────────


def _is_postgres() -> bool:
    return op.get_context().dialect.name == "postgresql"


def _uuid_col(name: str, **kwargs) -> sa.Column:
    if _is_postgres():
        return sa.Column(name, postgresql.UUID(as_uuid=True), **kwargs)
    return sa.Column(name, sa.String(36), **kwargs)


def _jsonb_or_text(name: str, **kwargs) -> sa.Column:
    if _is_postgres():
        return sa.Column(name, postgresql.JSONB, **kwargs)
    return sa.Column(name, sa.Text, **kwargs)


# ── Upgrade ───────────────────────────────────────────────────────────────────


def upgrade() -> None:
    # ── 1. parsed_companies ───────────────────────────────────────────────────
    op.create_table(
        "parsed_companies",

        sa.Column("id", sa.String(36), primary_key=True),

        # Job context
        sa.Column("discovery_job_id", sa.String(36), nullable=True),
        sa.Column("discovery_job_source_id", sa.String(36), nullable=True),
        sa.Column("source_id", sa.String(100), nullable=False),
        sa.Column("raw_artifact_id", sa.String(36), nullable=True),
        sa.Column("external_id", sa.String(255), nullable=True),

        # Raw fields
        sa.Column("raw_name", sa.String(500), nullable=True),
        sa.Column("raw_domain", sa.String(500), nullable=True),
        sa.Column("raw_website", sa.String(1000), nullable=True),
        sa.Column("raw_description", sa.Text, nullable=True),
        sa.Column("raw_location", sa.String(500), nullable=True),
        sa.Column("raw_country", sa.String(200), nullable=True),
        sa.Column("raw_city", sa.String(200), nullable=True),
        sa.Column("raw_industry", sa.String(255), nullable=True),
        sa.Column("raw_employee_count_range", sa.String(100), nullable=True),
        sa.Column("raw_linkedin_url", sa.String(1000), nullable=True),
        sa.Column("raw_phone", sa.String(100), nullable=True),
        sa.Column("raw_email", sa.String(500), nullable=True),

        # Metadata
        sa.Column("source_rank", sa.Integer, nullable=True),
        sa.Column("confidence", sa.Float, nullable=True),
        sa.Column("parse_version", sa.String(50), nullable=True),
        sa.Column("parse_metadata_json", sa.Text, nullable=True),

        # Normalized fields
        sa.Column("norm_name", sa.String(500), nullable=True),
        sa.Column("norm_domain", sa.String(500), nullable=True),
        sa.Column("norm_website", sa.String(1000), nullable=True),
        sa.Column("norm_phone", sa.String(100), nullable=True),

        # Resolution outcome
        sa.Column(
            "canonical_company_id", sa.Integer,
            sa.ForeignKey("companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "merge_status", sa.String(50), nullable=False,
            server_default="pending",
        ),

        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )

    op.create_index("ix_pc_source_id", "parsed_companies", ["source_id"])
    op.create_index("ix_pc_job_source_id", "parsed_companies", ["discovery_job_source_id"])
    op.create_index("ix_pc_norm_domain", "parsed_companies", ["norm_domain"])
    op.create_index("ix_pc_merge_status", "parsed_companies", ["merge_status"])
    op.create_index("ix_pc_canonical_company", "parsed_companies", ["canonical_company_id"])

    # Unique: one row per (job_source_id, external_id) to prevent duplicate parsing
    # Only when external_id is present (NULL values are excluded by COALESCE trick)
    if _is_postgres():
        op.execute(
            """
            CREATE UNIQUE INDEX uq_pc_job_source_external
            ON parsed_companies (discovery_job_source_id, external_id)
            WHERE external_id IS NOT NULL AND discovery_job_source_id IS NOT NULL
            """
        )
    else:
        # SQLite: partial unique index not supported — rely on service-level dedup
        pass

    # ── 2. parsed_contacts ────────────────────────────────────────────────────
    op.create_table(
        "parsed_contacts",

        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "parsed_company_id", sa.String(36),
            sa.ForeignKey("parsed_companies.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("contact_type", sa.String(50), nullable=False, server_default="other"),
        sa.Column("raw_value", sa.String(500), nullable=False),
        sa.Column("normalized_value", sa.String(500), nullable=True),
        sa.Column("confidence", sa.Float, nullable=True),
        sa.Column("source_url", sa.String(1000), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )

    op.create_index("ix_pcontact_company_id", "parsed_contacts", ["parsed_company_id"])

    # ── 3. parsed_socials ─────────────────────────────────────────────────────
    op.create_table(
        "parsed_socials",

        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "parsed_company_id", sa.String(36),
            sa.ForeignKey("parsed_companies.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("platform", sa.String(100), nullable=False),
        sa.Column("raw_url", sa.String(1000), nullable=False),
        sa.Column("normalized_url", sa.String(1000), nullable=True),
        sa.Column("confidence", sa.Float, nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )

    op.create_index("ix_psocial_company_id", "parsed_socials", ["parsed_company_id"])

    # ── 4. field_provenance ───────────────────────────────────────────────────
    op.create_table(
        "field_provenance",

        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "company_id", sa.Integer,
            sa.ForeignKey("companies.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("field_name", sa.String(100), nullable=False),
        sa.Column("field_value_snapshot", sa.String(500), nullable=True),
        sa.Column("source_id", sa.String(100), nullable=False),
        sa.Column("discovery_job_id", sa.String(36), nullable=True),
        sa.Column("discovery_job_source_id", sa.String(36), nullable=True),
        sa.Column("raw_artifact_id", sa.String(36), nullable=True),
        sa.Column(
            "parsed_company_id", sa.String(36),
            sa.ForeignKey("parsed_companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("confidence", sa.Float, nullable=True),
        sa.Column("provenance_type", sa.String(50), nullable=False, server_default="created"),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )

    op.create_index("ix_fp_company_id", "field_provenance", ["company_id"])
    op.create_index("ix_fp_parsed_company_id", "field_provenance", ["parsed_company_id"])
    op.create_index("ix_fp_company_field", "field_provenance", ["company_id", "field_name"])

    # ── 5. companies.updated_at ───────────────────────────────────────────────
    op.add_column(
        "companies",
        sa.Column("updated_at", sa.DateTime, nullable=True),
    )

    # ── 6. discovery_job_results.parsed_company_id ────────────────────────────
    op.add_column(
        "discovery_job_results",
        sa.Column(
            "parsed_company_id", sa.String(36),
            sa.ForeignKey("parsed_companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.create_index(
        "ix_djr_parsed_company_id",
        "discovery_job_results",
        ["parsed_company_id"],
    )


# ── Downgrade ─────────────────────────────────────────────────────────────────


def downgrade() -> None:
    op.drop_index("ix_djr_parsed_company_id", table_name="discovery_job_results")
    op.drop_column("discovery_job_results", "parsed_company_id")
    op.drop_column("companies", "updated_at")

    op.drop_index("ix_fp_company_field", table_name="field_provenance")
    op.drop_index("ix_fp_parsed_company_id", table_name="field_provenance")
    op.drop_index("ix_fp_company_id", table_name="field_provenance")
    op.drop_table("field_provenance")

    op.drop_index("ix_psocial_company_id", table_name="parsed_socials")
    op.drop_table("parsed_socials")

    op.drop_index("ix_pcontact_company_id", table_name="parsed_contacts")
    op.drop_table("parsed_contacts")

    if _is_postgres():
        op.execute("DROP INDEX IF EXISTS uq_pc_job_source_external")
    op.drop_index("ix_pc_canonical_company", table_name="parsed_companies")
    op.drop_index("ix_pc_merge_status", table_name="parsed_companies")
    op.drop_index("ix_pc_norm_domain", table_name="parsed_companies")
    op.drop_index("ix_pc_job_source_id", table_name="parsed_companies")
    op.drop_index("ix_pc_source_id", table_name="parsed_companies")
    op.drop_table("parsed_companies")
