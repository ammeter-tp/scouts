"""
Company Read Model — denormalized serving layer for product search/listing.

Architecture principles:
  - This table is a derived read-only projection of canonical company data.
  - It is NOT the system of record — the canonical `companies` table is.
  - It is updated asynchronously via CompanyReadModelProjector after any
    write-side change (merge, verification, scoring, enrichment).
  - Search and listing endpoints query THIS table, not raw Company joins.
  - Eventual consistency is acceptable; staleness window is seconds to minutes.

Ownership of fields:
  company_id              ← companies.id
  display_name/domain/etc ← companies.*
  score/score_updated_at  ← company_scores.score
  has_verified_*/counts   ← verification_summaries.*
  verification_score      ← verification_summaries.verification_score
  signals_count/flags     ← signals (aggregated)
  source_count            ← discovery_job_results (distinct sources)
  last_discovered_at      ← max(discovery_job_results.created_at)
  last_enriched_at        ← company_analyses.created_at
  last_verified_at        ← verification_summaries.last_verified_at
  search_text             ← computed: name + domain + industry + country

Indexes:
  company_id (unique)     — point lookup
  domain                  — domain filter
  normalized_name         — name sort/search
  country                 — geo filter
  industry                — industry filter
  score                   — score sort
  has_verified_email      — verified filter
  has_verified_phone      — verified filter
  updated_at              — freshness sort
  search_text (if FTS)    — full-text search

TODO Phase 2: add PostgreSQL tsvector generated column + GIN index for full-text search
TODO Phase 2: add trigram index on display_name for fuzzy search
"""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, Index, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class CompanyReadModel(Base):
    """
    Denormalized read model for one canonical Company.

    One row per company_id.
    Refreshed asynchronously after write-side events via Celery.
    """

    __tablename__ = "company_read_models"

    # ── Identity ──────────────────────────────────────────────────────────────

    # company_id is the logical PK and the FK-equivalent link to companies.id.
    # Declared as Integer primary key to allow direct JOIN if ever needed,
    # without introducing a real FK constraint that could cause cascade issues
    # during projection rebuilds.
    company_id: Mapped[int] = mapped_column(
        Integer, primary_key=True, autoincrement=False
    )

    # ── Canonical fields ──────────────────────────────────────────────────────

    display_name: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    normalized_name: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    domain: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    website: Mapped[str | None] = mapped_column(String(500), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Location
    location: Mapped[str | None] = mapped_column(String(255), nullable=True)
    country: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    industry: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    employee_range: Mapped[str | None] = mapped_column(String(100), nullable=True)

    # ── Score ─────────────────────────────────────────────────────────────────

    score: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    score_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    # ── Verification summary ──────────────────────────────────────────────────

    has_verified_email: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, index=True
    )
    verified_email_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )
    has_verified_phone: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, index=True
    )
    verified_phone_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )
    has_valid_social: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False
    )
    social_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    verification_score: Mapped[float | None] = mapped_column(Float, nullable=True)

    # ── Signal summary ────────────────────────────────────────────────────────

    signals_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    # JSON array of distinct signal keys (e.g. ["hiring", "funding"])
    signal_flags_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    # ── Source / discovery summary ────────────────────────────────────────────

    source_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    # ── Timestamps ────────────────────────────────────────────────────────────

    last_discovered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_enriched_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_verified_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    # Tracks when this projection was last rebuilt
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow,
        onupdate=datetime.utcnow, index=True,
    )

    # ── Search text ───────────────────────────────────────────────────────────

    # Concatenated searchable text for ILIKE/full-text queries.
    # Populated by projector: "name domain industry country"
    # TODO Phase 2: replace with PostgreSQL tsvector generated column + GIN index
    search_text: Mapped[str | None] = mapped_column(Text, nullable=True)

    # ── Composite indexes ─────────────────────────────────────────────────────

    __table_args__ = (
        Index("ix_crm_country_industry", "country", "industry"),
        Index("ix_crm_score_verified", "score", "has_verified_email"),
        Index("ix_crm_updated_at", "updated_at"),
    )
