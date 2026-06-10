"""Dataset / Open Data Ingestion Layer — dataset_sources, dataset_import_jobs, dataset_records

Revision ID: g7h8i9j0k1l2
Revises: f6a7b8c9d0e1
Create Date: 2026-03-23

New tables:
  dataset_sources       — registered dataset/open-data source descriptors
  dataset_import_jobs   — one batch import run (job lifecycle tracking)
  dataset_records       — one row-level ingestion record per job row

Architecture notes:
  - dataset_sources uses string UUIDs as PK (consistent with parse/verification layers)
  - dataset_records links to parsed_companies (nullable, via parsed_company_id)
    and to canonical companies (nullable, via canonical_company_id)
  - dataset_records.dataset_source_id references dataset_sources (RESTRICT: keep
    records after job is deleted for audit)
  - dataset_import_jobs.dataset_source_id also RESTRICT for same reason

Indexes:
  dataset_sources:      code (unique)
  dataset_import_jobs:  dataset_source_id, status, created_at
  dataset_records:      dataset_import_job_id, dataset_source_id, processing_status,
                        external_record_id, canonical_company_id, normalized_key,
                        chunk_id
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

# ── Revision identifiers ──────────────────────────────────────────────────────

revision = "g7h8i9j0k1l2"
down_revision = "f6a7b8c9d0e1"
branch_labels = None
depends_on = None


# ── upgrade ───────────────────────────────────────────────────────────────────


def upgrade() -> None:
    # ── dataset_sources ───────────────────────────────────────────────────────
    op.create_table(
        "dataset_sources",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("code", sa.String(100), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column(
            "source_type",
            sa.String(50),
            nullable=False,
            server_default="csv",
        ),
        sa.Column("enabled", sa.Boolean, nullable=False, server_default=sa.text("true")),
        sa.Column("origin_url", sa.String(1000), nullable=True),
        sa.Column("mapping_config_json", sa.Text, nullable=True),
        sa.Column("default_priority", sa.Integer, nullable=True),
        sa.Column("metadata_json", sa.Text, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.create_index(
        "ix_dataset_sources_code", "dataset_sources", ["code"], unique=True
    )

    # ── dataset_import_jobs ───────────────────────────────────────────────────
    op.create_table(
        "dataset_import_jobs",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "dataset_source_id",
            sa.String(36),
            sa.ForeignKey("dataset_sources.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(50),
            nullable=False,
            server_default="pending",
        ),
        sa.Column("input_path", sa.String(2000), nullable=False),
        sa.Column("file_name", sa.String(500), nullable=True),
        sa.Column("total_records", sa.Integer, nullable=True),
        sa.Column("processed_records", sa.Integer, nullable=False, server_default="0"),
        sa.Column("successful_records", sa.Integer, nullable=False, server_default="0"),
        sa.Column("failed_records", sa.Integer, nullable=False, server_default="0"),
        sa.Column("skipped_records", sa.Integer, nullable=False, server_default="0"),
        sa.Column("chunk_count", sa.Integer, nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_message", sa.Text, nullable=True),
        sa.Column("config_json", sa.Text, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.create_index(
        "ix_dij_dataset_source_id", "dataset_import_jobs", ["dataset_source_id"]
    )
    op.create_index(
        "ix_dij_status", "dataset_import_jobs", ["status"]
    )
    op.create_index(
        "ix_dij_created_at", "dataset_import_jobs", ["created_at"]
    )

    # ── dataset_records ───────────────────────────────────────────────────────
    op.create_table(
        "dataset_records",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "dataset_import_job_id",
            sa.String(36),
            sa.ForeignKey("dataset_import_jobs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "dataset_source_id",
            sa.String(36),
            sa.ForeignKey("dataset_sources.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("external_record_id", sa.String(500), nullable=True),
        sa.Column("normalized_key", sa.String(500), nullable=True),
        sa.Column("raw_payload_json", sa.Text, nullable=False),
        sa.Column(
            "processing_status",
            sa.String(50),
            nullable=False,
            server_default="pending",
        ),
        sa.Column(
            "parsed_company_id",
            sa.String(36),
            sa.ForeignKey("parsed_companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "canonical_company_id",
            sa.Integer,
            sa.ForeignKey("companies.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("row_number", sa.Integer, nullable=True),
        sa.Column("chunk_id", sa.Integer, nullable=True),
        sa.Column("error_message", sa.Text, nullable=True),
        sa.Column("confidence", sa.Float, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.create_index(
        "ix_dr_dataset_import_job_id",
        "dataset_records",
        ["dataset_import_job_id"],
    )
    op.create_index(
        "ix_dr_dataset_source_id",
        "dataset_records",
        ["dataset_source_id"],
    )
    op.create_index(
        "ix_dr_processing_status",
        "dataset_records",
        ["processing_status"],
    )
    op.create_index(
        "ix_dr_external_record_id",
        "dataset_records",
        ["external_record_id"],
    )
    op.create_index(
        "ix_dr_canonical_company_id",
        "dataset_records",
        ["canonical_company_id"],
    )
    op.create_index(
        "ix_dr_normalized_key",
        "dataset_records",
        ["normalized_key"],
    )
    op.create_index(
        "ix_dr_chunk_id",
        "dataset_records",
        ["chunk_id"],
    )


# ── downgrade ─────────────────────────────────────────────────────────────────


def downgrade() -> None:
    # Drop indexes first, then tables (cascade on FK is handled by DROP TABLE)
    op.drop_index("ix_dr_chunk_id", table_name="dataset_records")
    op.drop_index("ix_dr_normalized_key", table_name="dataset_records")
    op.drop_index("ix_dr_canonical_company_id", table_name="dataset_records")
    op.drop_index("ix_dr_external_record_id", table_name="dataset_records")
    op.drop_index("ix_dr_processing_status", table_name="dataset_records")
    op.drop_index("ix_dr_dataset_source_id", table_name="dataset_records")
    op.drop_index("ix_dr_dataset_import_job_id", table_name="dataset_records")
    op.drop_table("dataset_records")

    op.drop_index("ix_dij_created_at", table_name="dataset_import_jobs")
    op.drop_index("ix_dij_status", table_name="dataset_import_jobs")
    op.drop_index("ix_dij_dataset_source_id", table_name="dataset_import_jobs")
    op.drop_table("dataset_import_jobs")

    op.drop_index("ix_dataset_sources_code", table_name="dataset_sources")
    op.drop_table("dataset_sources")
