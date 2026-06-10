"""
Verification Layer — domain models.

Three first-class verification tables:
  email_verifications    — syntax + domain + MX + risky heuristics per email value
  phone_verifications    — format + region + E.164 validation per phone number
  social_verifications   — URL structure + platform match per social link

Plus one aggregated summary:
  verification_summaries — per-company cached summary for scoring / export

Design decisions:
- Each table has explicit status enum + numeric confidence
- Separate tables per verification type (different semantics, different query patterns)
- FK to parsed_contact_id / parsed_social_id for traceability
- FK to company_id for company-level aggregation
- expires_at enables scheduled re-verification for time-sensitive results
- verification_metadata_json stores provider-specific data for future enrichment
- VerificationSummary is denormalized cache; rebuilt by VerificationSummaryService
"""
from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


# ── Status enumerations ───────────────────────────────────────────────────────


class EmailVerificationStatus(str, Enum):
    UNVERIFIED = "unverified"          # not yet processed
    SYNTAX_VALID = "syntax_valid"      # passes regex/syntax check
    DOMAIN_VALID = "domain_valid"      # domain is well-formed, resolves
    VALID = "valid"                    # MX present, not disposable, not catch-all
    INVALID = "invalid"                # clearly invalid (bad syntax, nonexistent domain)
    RISKY = "risky"                    # valid structure but risk signals present


class PhoneVerificationStatus(str, Enum):
    UNVERIFIED = "unverified"
    FORMAT_VALID = "format_valid"      # passes basic format check
    REGION_CONSISTENT = "region_consistent"  # country/region code is consistent
    VALID = "valid"                    # valid per phonenumbers lib
    INVALID = "invalid"
    RISKY = "risky"                    # valid but VOIP/unassigned/suspicious type


class SocialVerificationStatus(str, Enum):
    UNVERIFIED = "unverified"
    URL_VALID = "url_valid"            # well-formed URL
    PLATFORM_MATCH = "platform_match"  # URL matches platform pattern
    VALID = "valid"                    # platform match + profile slug extracted
    INVALID = "invalid"                # malformed / wrong platform / empty
    BROKEN = "broken"                  # HTTP check returned 4xx/5xx (if performed)
    RISKY = "risky"                    # suspicious URL or mismatched platform


# ── EmailVerification ─────────────────────────────────────────────────────────


class EmailVerification(Base):
    """
    Verification record for one email value.

    Multiple verifications per email are allowed over time (recheck lifecycle).
    Dedup key: (normalized_value, company_id) or (parsed_contact_id).
    Latest record per parsed_contact_id is the authoritative result.
    """

    __tablename__ = "email_verifications"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )

    # Context
    company_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    parsed_contact_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey("parsed_contacts.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # Input
    target_value: Mapped[str] = mapped_column(String(500), nullable=False)
    normalized_value: Mapped[str | None] = mapped_column(
        String(500), nullable=True, index=True
    )

    # Verification outcome
    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=EmailVerificationStatus.UNVERIFIED.value,
        index=True,
    )
    confidence: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # Granular checks
    syntax_valid: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    domain_valid: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    mx_present: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    catch_all_risk: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    disposable_domain: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    role_account: Mapped[bool | None] = mapped_column(Boolean, nullable=True)

    # Provider-specific or extended data
    verification_metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Temporal
    checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=datetime.utcnow, onupdate=datetime.utcnow
    )


# ── PhoneVerification ─────────────────────────────────────────────────────────


class PhoneVerification(Base):
    """
    Verification record for one phone number value.
    """

    __tablename__ = "phone_verifications"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )

    company_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    parsed_contact_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey("parsed_contacts.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    target_value: Mapped[str] = mapped_column(String(100), nullable=False)
    normalized_value: Mapped[str | None] = mapped_column(
        String(100), nullable=True, index=True
    )

    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=PhoneVerificationStatus.UNVERIFIED.value,
        index=True,
    )
    confidence: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # Granular checks
    format_valid: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    region_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    country_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    number_type: Mapped[str | None] = mapped_column(String(50), nullable=True)

    validation_metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=datetime.utcnow, onupdate=datetime.utcnow
    )


# ── SocialVerification ────────────────────────────────────────────────────────


class SocialVerification(Base):
    """
    Verification record for one social media URL.
    """

    __tablename__ = "social_verifications"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )

    company_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    parsed_social_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey("parsed_socials.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    platform: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    target_url: Mapped[str] = mapped_column(String(1000), nullable=False)
    normalized_url: Mapped[str | None] = mapped_column(
        String(1000), nullable=True, index=True
    )

    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=SocialVerificationStatus.UNVERIFIED.value,
        index=True,
    )
    confidence: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # Granular checks
    reachable: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    platform_match: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # Extracted profile slug or company identifier
    company_match_hint: Mapped[str | None] = mapped_column(String(500), nullable=True)

    verification_metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=datetime.utcnow, onupdate=datetime.utcnow
    )


# ── VerificationSummary ───────────────────────────────────────────────────────


class VerificationSummary(Base):
    """
    Per-company denormalized verification cache.

    Rebuilt by VerificationSummaryService after verification tasks complete.
    One row per company. Safe to overwrite on each refresh.

    Consumed by:
    - scoring (confidence-based lead quality)
    - export (prefer verified emails/phones)
    - future read models / API responses
    """

    __tablename__ = "verification_summaries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    company_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )

    # Email summary
    has_verified_email: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False
    )
    verified_email_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )
    best_email: Mapped[str | None] = mapped_column(String(500), nullable=True)
    best_email_confidence: Mapped[float | None] = mapped_column(Float, nullable=True)

    # Phone summary
    has_verified_phone: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False
    )
    verified_phone_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )
    best_phone: Mapped[str | None] = mapped_column(String(100), nullable=True)
    best_phone_confidence: Mapped[float | None] = mapped_column(Float, nullable=True)

    # Social summary
    has_valid_social: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False
    )
    verified_social_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )

    # Overall
    verification_score: Mapped[float] = mapped_column(
        Float, nullable=False, default=0.0
    )
    last_verified_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=datetime.utcnow, onupdate=datetime.utcnow
    )
