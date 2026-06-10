"""
Parse Layer — domain models.

These models persist structured adapter output BEFORE canonical merge.
They form the stable intermediate layer between raw HTTP artifacts and the
canonical Company table.

Table overview:
  parsed_companies   — one row per DiscoveredCandidate from an adapter
  parsed_contacts    — email/phone candidates linked to a parsed company
  parsed_socials     — social media URL candidates linked to a parsed company
  field_provenance   — field-level audit trail for canonical company updates

Design decisions:
- raw_* fields preserve exactly what the adapter produced (no mutation)
- norm_* fields are populated by NormalizationService before matching
- canonical_company_id + merge_status track resolution outcome
- field_provenance uses Integer FK for company_id (existing Company.id is Integer)
- All UUID PKs (except company_id references which are Integer)
"""
from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import DateTime, Float, ForeignKey, Integer, String, Text, Boolean
from sqlalchemy.orm import Mapped, Session, mapped_column, relationship

from app.db.base import Base


# ── Enumerations ──────────────────────────────────────────────────────────────


class ParsedContactType(str, Enum):
    EMAIL = "email"
    PHONE = "phone"
    OTHER = "other"


class MergeStatus(str, Enum):
    PENDING = "pending"      # not yet through normalization pipeline
    MATCHED = "matched"      # linked to existing canonical company
    CREATED = "created"      # new canonical company was created from this record
    UPDATED = "updated"      # existing company was updated from this record
    SKIPPED = "skipped"      # nothing to do (empty/duplicate candidate)
    FAILED = "failed"        # normalization/merge raised an unhandled error


class ProvenanceType(str, Enum):
    CREATED = "created"      # field was set on a new company record
    UPDATED = "updated"      # field was overwritten on an existing record
    CONFIRMED = "confirmed"  # field value matched existing — no change made
    SKIPPED = "skipped"      # field skipped (existing value preserved)


# ── ParsedCompany ─────────────────────────────────────────────────────────────


class ParsedCompany(Base):
    """
    One structured company candidate from a source adapter parse run.

    Lifecycle:
      1. Created by ParsePersistenceService after adapter.parse_search_response()
      2. norm_* fields populated by NormalizationService
      3. canonical_company_id + merge_status updated by CanonicalMergeService
    """

    __tablename__ = "parsed_companies"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )

    # ── Job context ───────────────────────────────────────────────────────────
    discovery_job_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, index=True
    )
    discovery_job_source_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True, index=True
    )
    source_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    # UUID of the RawArtifact this was parsed from (denormalized for tracing)
    raw_artifact_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    # Source's own record identifier (enables cross-run dedup)
    external_id: Mapped[str | None] = mapped_column(String(255), nullable=True)

    # ── Raw fields (exactly as adapter produced) ──────────────────────────────
    raw_name: Mapped[str | None] = mapped_column(String(500), nullable=True)
    raw_domain: Mapped[str | None] = mapped_column(String(500), nullable=True)
    raw_website: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    raw_description: Mapped[str | None] = mapped_column(Text, nullable=True)
    raw_location: Mapped[str | None] = mapped_column(String(500), nullable=True)
    raw_country: Mapped[str | None] = mapped_column(String(200), nullable=True)
    raw_city: Mapped[str | None] = mapped_column(String(200), nullable=True)
    raw_industry: Mapped[str | None] = mapped_column(String(255), nullable=True)
    raw_employee_count_range: Mapped[str | None] = mapped_column(String(100), nullable=True)
    raw_linkedin_url: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    raw_phone: Mapped[str | None] = mapped_column(String(100), nullable=True)
    raw_email: Mapped[str | None] = mapped_column(String(500), nullable=True)

    # ── Source metadata ───────────────────────────────────────────────────────
    source_rank: Mapped[int | None] = mapped_column(Integer, nullable=True)
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
    parse_version: Mapped[str | None] = mapped_column(String(50), nullable=True)
    # Adapter-specific parse metadata (page number, URL, etc.)
    parse_metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    # ── Normalized fields (populated by NormalizationService) ─────────────────
    norm_name: Mapped[str | None] = mapped_column(String(500), nullable=True)
    norm_domain: Mapped[str | None] = mapped_column(String(500), nullable=True, index=True)
    norm_website: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    norm_phone: Mapped[str | None] = mapped_column(String(100), nullable=True)

    # ── Resolution outcome ────────────────────────────────────────────────────
    # Integer FK — Company.id is Integer in this codebase
    canonical_company_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    merge_status: Mapped[str] = mapped_column(
        String(50),
        default=MergeStatus.PENDING.value,
        nullable=False,
        index=True,
        server_default="pending",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )

    # ── Relationships ─────────────────────────────────────────────────────────
    contacts: Mapped[list["ParsedContact"]] = relationship(
        "ParsedContact", back_populates="parsed_company", cascade="all, delete-orphan"
    )
    socials: Mapped[list["ParsedSocial"]] = relationship(
        "ParsedSocial", back_populates="parsed_company", cascade="all, delete-orphan"
    )


# ── ParsedContact ─────────────────────────────────────────────────────────────


class ParsedContact(Base):
    """
    Email or phone candidate linked to a ParsedCompany.
    normalized_value is populated by NormalizationService.
    """

    __tablename__ = "parsed_contacts"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    parsed_company_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("parsed_companies.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    contact_type: Mapped[str] = mapped_column(
        String(50), nullable=False, default=ParsedContactType.OTHER.value
    )
    raw_value: Mapped[str] = mapped_column(String(500), nullable=False)
    normalized_value: Mapped[str | None] = mapped_column(String(500), nullable=True)
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
    source_url: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )

    parsed_company: Mapped["ParsedCompany"] = relationship(
        "ParsedCompany", back_populates="contacts"
    )


# ── ParsedSocial ──────────────────────────────────────────────────────────────


class ParsedSocial(Base):
    """
    Social media URL candidate linked to a ParsedCompany.
    normalized_url is populated by NormalizationService.
    """

    __tablename__ = "parsed_socials"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    parsed_company_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("parsed_companies.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    platform: Mapped[str] = mapped_column(String(100), nullable=False)
    raw_url: Mapped[str] = mapped_column(String(1000), nullable=False)
    normalized_url: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )

    parsed_company: Mapped["ParsedCompany"] = relationship(
        "ParsedCompany", back_populates="socials"
    )


# ── FieldProvenance ───────────────────────────────────────────────────────────


class FieldProvenance(Base):
    """
    Field-level audit trail for canonical company data.

    One row per (company_id, field_name, source_id, parsed_company_id).
    When a field is set or updated on a Company, a FieldProvenance row is
    created linking the new value back to the source, job, artifact, and
    parsed entity that produced it.

    This supports future trust scoring, verification workflows, and debugging.
    """

    __tablename__ = "field_provenance"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )

    # ── What was changed ──────────────────────────────────────────────────────
    company_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    field_name: Mapped[str] = mapped_column(String(100), nullable=False)
    # First 500 chars of the value at the time it was written
    field_value_snapshot: Mapped[str | None] = mapped_column(String(500), nullable=True)

    # ── Where it came from ────────────────────────────────────────────────────
    source_id: Mapped[str] = mapped_column(String(100), nullable=False)
    discovery_job_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    discovery_job_source_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    raw_artifact_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    parsed_company_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey("parsed_companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # ── Confidence and type ───────────────────────────────────────────────────
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
    provenance_type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=ProvenanceType.CREATED.value,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )
