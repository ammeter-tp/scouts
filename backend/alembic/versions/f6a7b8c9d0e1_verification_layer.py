"""Verification Layer — email, phone, social verification tables + summary

Revision ID: f6a7b8c9d0e1
Revises: e5f6a7b8c9d0
Create Date: 2026-03-23

New tables:
  email_verifications     — syntax + domain + MX + heuristic results per email
  phone_verifications     — format + region + validity per phone number
  social_verifications    — URL structure + platform match per social link
  verification_summaries  — per-company denormalized verification cache

Indexes:
  email_verifications:  company_id, parsed_contact_id, normalized_value,
                        status, checked_at, expires_at
  phone_verifications:  company_id, parsed_contact_id, normalized_value,
                        status, checked_at, expires_at
  social_verifications: company_id, parsed_social_id, normalized_url,
                        platform, status, checked_at, expires_at
  verification_summaries: company_id (unique)
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op


# ── Revision identifiers ──────────────────────────────────────────────────────

revision = "f6a7b8c9d0e1"
down_revision = "e5f6a7b8c9d0"
branch_labels = None
depends_on = None


# ── Upgrade ───────────────────────────────────────────────────────────────────


def upgrade() -> None:
    # ── 1. email_verifications ────────────────────────────────────────────────
    op.create_table(
        "email_verifications",

        sa.Column("id", sa.String(36), primary_key=True),

        sa.Column(
            "company_id", sa.Integer,
            sa.ForeignKey("companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "parsed_contact_id", sa.String(36),
            sa.ForeignKey("parsed_contacts.id", ondelete="SET NULL"),
            nullable=True,
        ),

        sa.Column("target_value", sa.String(500), nullable=False),
        sa.Column("normalized_value", sa.String(500), nullable=True),

        sa.Column("status", sa.String(50), nullable=False, server_default="unverified"),
        sa.Column("confidence", sa.Float, nullable=False, server_default="0.0"),

        sa.Column("syntax_valid", sa.Boolean, nullable=True),
        sa.Column("domain_valid", sa.Boolean, nullable=True),
        sa.Column("mx_present", sa.Boolean, nullable=True),
        sa.Column("catch_all_risk", sa.Boolean, nullable=True),
        sa.Column("disposable_domain", sa.Boolean, nullable=True),
        sa.Column("role_account", sa.Boolean, nullable=True),
        sa.Column("verification_metadata_json", sa.Text, nullable=True),

        sa.Column(
            "checked_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.create_index("ix_ev_company_id", "email_verifications", ["company_id"])
    op.create_index("ix_ev_parsed_contact_id", "email_verifications", ["parsed_contact_id"])
    op.create_index("ix_ev_normalized_value", "email_verifications", ["normalized_value"])
    op.create_index("ix_ev_status", "email_verifications", ["status"])
    op.create_index("ix_ev_checked_at", "email_verifications", ["checked_at"])
    op.create_index("ix_ev_expires_at", "email_verifications", ["expires_at"])

    # ── 2. phone_verifications ────────────────────────────────────────────────
    op.create_table(
        "phone_verifications",

        sa.Column("id", sa.String(36), primary_key=True),

        sa.Column(
            "company_id", sa.Integer,
            sa.ForeignKey("companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "parsed_contact_id", sa.String(36),
            sa.ForeignKey("parsed_contacts.id", ondelete="SET NULL"),
            nullable=True,
        ),

        sa.Column("target_value", sa.String(100), nullable=False),
        sa.Column("normalized_value", sa.String(100), nullable=True),

        sa.Column("status", sa.String(50), nullable=False, server_default="unverified"),
        sa.Column("confidence", sa.Float, nullable=False, server_default="0.0"),

        sa.Column("format_valid", sa.Boolean, nullable=True),
        sa.Column("region_code", sa.String(10), nullable=True),
        sa.Column("country_code", sa.String(10), nullable=True),
        sa.Column("number_type", sa.String(50), nullable=True),
        sa.Column("validation_metadata_json", sa.Text, nullable=True),

        sa.Column(
            "checked_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.create_index("ix_pv_company_id", "phone_verifications", ["company_id"])
    op.create_index("ix_pv_parsed_contact_id", "phone_verifications", ["parsed_contact_id"])
    op.create_index("ix_pv_normalized_value", "phone_verifications", ["normalized_value"])
    op.create_index("ix_pv_status", "phone_verifications", ["status"])
    op.create_index("ix_pv_checked_at", "phone_verifications", ["checked_at"])
    op.create_index("ix_pv_expires_at", "phone_verifications", ["expires_at"])

    # ── 3. social_verifications ───────────────────────────────────────────────
    op.create_table(
        "social_verifications",

        sa.Column("id", sa.String(36), primary_key=True),

        sa.Column(
            "company_id", sa.Integer,
            sa.ForeignKey("companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "parsed_social_id", sa.String(36),
            sa.ForeignKey("parsed_socials.id", ondelete="SET NULL"),
            nullable=True,
        ),

        sa.Column("platform", sa.String(100), nullable=False),
        sa.Column("target_url", sa.String(1000), nullable=False),
        sa.Column("normalized_url", sa.String(1000), nullable=True),

        sa.Column("status", sa.String(50), nullable=False, server_default="unverified"),
        sa.Column("confidence", sa.Float, nullable=False, server_default="0.0"),

        sa.Column("reachable", sa.Boolean, nullable=True),
        sa.Column("platform_match", sa.Boolean, nullable=True),
        sa.Column("company_match_hint", sa.String(500), nullable=True),
        sa.Column("verification_metadata_json", sa.Text, nullable=True),

        sa.Column(
            "checked_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.create_index("ix_sv_company_id", "social_verifications", ["company_id"])
    op.create_index("ix_sv_parsed_social_id", "social_verifications", ["parsed_social_id"])
    op.create_index("ix_sv_normalized_url", "social_verifications", ["normalized_url"])
    op.create_index("ix_sv_platform", "social_verifications", ["platform"])
    op.create_index("ix_sv_status", "social_verifications", ["status"])
    op.create_index("ix_sv_checked_at", "social_verifications", ["checked_at"])
    op.create_index("ix_sv_expires_at", "social_verifications", ["expires_at"])

    # ── 4. verification_summaries ─────────────────────────────────────────────
    op.create_table(
        "verification_summaries",

        sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
        sa.Column(
            "company_id", sa.Integer,
            sa.ForeignKey("companies.id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        ),

        sa.Column("has_verified_email", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("verified_email_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("best_email", sa.String(500), nullable=True),
        sa.Column("best_email_confidence", sa.Float, nullable=True),

        sa.Column("has_verified_phone", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("verified_phone_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("best_phone", sa.String(100), nullable=True),
        sa.Column("best_phone_confidence", sa.Float, nullable=True),

        sa.Column("has_valid_social", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("verified_social_count", sa.Integer, nullable=False, server_default="0"),

        sa.Column("verification_score", sa.Float, nullable=False, server_default="0.0"),
        sa.Column("last_verified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.create_index(
        "ix_vs_company_id", "verification_summaries", ["company_id"], unique=True
    )


# ── Downgrade ─────────────────────────────────────────────────────────────────


def downgrade() -> None:
    op.drop_index("ix_vs_company_id", table_name="verification_summaries")
    op.drop_table("verification_summaries")

    for idx in ["ix_sv_expires_at", "ix_sv_checked_at", "ix_sv_status",
                "ix_sv_platform", "ix_sv_normalized_url", "ix_sv_parsed_social_id",
                "ix_sv_company_id"]:
        op.drop_index(idx, table_name="social_verifications")
    op.drop_table("social_verifications")

    for idx in ["ix_pv_expires_at", "ix_pv_checked_at", "ix_pv_status",
                "ix_pv_normalized_value", "ix_pv_parsed_contact_id", "ix_pv_company_id"]:
        op.drop_index(idx, table_name="phone_verifications")
    op.drop_table("phone_verifications")

    for idx in ["ix_ev_expires_at", "ix_ev_checked_at", "ix_ev_status",
                "ix_ev_normalized_value", "ix_ev_parsed_contact_id", "ix_ev_company_id"]:
        op.drop_index(idx, table_name="email_verifications")
    op.drop_table("email_verifications")
