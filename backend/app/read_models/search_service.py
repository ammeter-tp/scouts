"""
Read Model Search Service

Fast database search over company_read_models.

Design:
  - All queries hit company_read_models — never raw Company + joins
  - Pagination, sorting, and filters operate on indexed read model columns
  - search_text uses ILIKE for substring matching (suitable for SQLite + PostgreSQL)
  - TODO Phase 2: PostgreSQL tsvector + ts_rank for relevance scoring
  - TODO Phase 2: trigram index on display_name for fuzzy search

Supported filters:
  query       — ILIKE match on search_text (name/domain/industry/country)
  domain      — exact or ILIKE match on domain
  country     — ILIKE match on country
  industry    — ILIKE match on industry
  score_min   — minimum score (inclusive)
  score_max   — maximum score (inclusive)
  has_verified_email — boolean filter
  has_verified_phone — boolean filter

Supported sorts (sort_by):
  score       — descending, NULLs last
  name        — display_name ascending
  updated_at  — projection recency descending
  verified    — has_verified_email descending, then score descending
  (default)   → updated_at descending

Response shape: list of CompanySearchResult (pydantic), not raw ORM objects.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy.orm import Session

from app.read_models.company_read_model import CompanyReadModel

logger = logging.getLogger(__name__)

# Sentinel for "no read model available" fallback
_FALLBACK_THRESHOLD_ROWS = 0


# ── Response dataclass ────────────────────────────────────────────────────────


@dataclass
class CompanySearchResult:
    company_id: int
    display_name: str | None
    domain: str | None
    website: str | None
    location: str | None
    country: str | None
    industry: str | None
    employee_range: str | None
    score: int | None
    has_verified_email: bool
    verified_email_count: int
    has_verified_phone: bool
    verified_phone_count: int
    has_valid_social: bool
    verification_score: float | None
    signals_count: int
    source_count: int
    last_discovered_at: datetime | None
    last_verified_at: datetime | None
    updated_at: datetime


@dataclass
class CompanySearchPage:
    items: list[CompanySearchResult]
    total: int
    page: int
    limit: int
    query: str | None
    used_read_model: bool  # False if fallback was used


# ── ReadModelSearchService ────────────────────────────────────────────────────


class ReadModelSearchService:
    """
    Executes fast product search queries against company_read_models.
    """

    @classmethod
    def search(
        cls,
        db: Session,
        query: str | None = None,
        domain: str | None = None,
        country: str | None = None,
        industry: str | None = None,
        score_min: int | None = None,
        score_max: int | None = None,
        has_verified_email: bool | None = None,
        has_verified_phone: bool | None = None,
        sort_by: str = "updated_at",
        page: int = 1,
        limit: int = 20,
    ) -> CompanySearchPage:
        """
        Execute a paginated search over company_read_models.

        Falls back to canonical company table if read model is empty.
        """
        # Check if read model is populated
        row_count = db.query(CompanyReadModel).limit(1).count()
        if row_count == _FALLBACK_THRESHOLD_ROWS:
            logger.info(
                "read_model_fallback: read_model_empty, using canonical query"
            )
            return cls._canonical_fallback(
                db=db, query=query, country=country, industry=industry,
                sort_by=sort_by, page=page, limit=limit,
            )

        q = db.query(CompanyReadModel)

        # ── Filters ───────────────────────────────────────────────────────────
        if query:
            q = q.filter(
                CompanyReadModel.search_text.ilike(f"%{query.lower()}%")
            )
        if domain:
            domain_clean = domain.lower().strip()
            q = q.filter(
                CompanyReadModel.domain.ilike(f"%{domain_clean}%")
            )
        if country:
            q = q.filter(
                CompanyReadModel.country.ilike(f"%{country}%")
            )
        if industry:
            q = q.filter(
                CompanyReadModel.industry.ilike(f"%{industry}%")
            )
        if score_min is not None:
            q = q.filter(CompanyReadModel.score >= score_min)
        if score_max is not None:
            q = q.filter(CompanyReadModel.score <= score_max)
        if has_verified_email is True:
            q = q.filter(CompanyReadModel.has_verified_email.is_(True))
        if has_verified_email is False:
            q = q.filter(CompanyReadModel.has_verified_email.is_(False))
        if has_verified_phone is True:
            q = q.filter(CompanyReadModel.has_verified_phone.is_(True))
        if has_verified_phone is False:
            q = q.filter(CompanyReadModel.has_verified_phone.is_(False))

        # ── Sorting ───────────────────────────────────────────────────────────
        q = _apply_sort(q, sort_by)

        # ── Pagination ────────────────────────────────────────────────────────
        total = q.count()
        offset = (page - 1) * limit
        rows = q.offset(offset).limit(limit).all()

        items = [_to_result(row) for row in rows]

        logger.debug(
            "read_model_search: query=%r total=%d page=%d limit=%d sort=%s",
            query, total, page, limit, sort_by,
        )

        return CompanySearchPage(
            items=items,
            total=total,
            page=page,
            limit=limit,
            query=query,
            used_read_model=True,
        )

    @classmethod
    def get_by_company_id(
        cls, db: Session, company_id: int
    ) -> CompanySearchResult | None:
        """Point lookup for a single company from read model."""
        row = (
            db.query(CompanyReadModel)
            .filter(CompanyReadModel.company_id == company_id)
            .first()
        )
        return _to_result(row) if row else None

    @classmethod
    def estimate_coverage(
        cls,
        db: Session,
        query: str | None = None,
        domain: str | None = None,
        country: str | None = None,
        industry: str | None = None,
        desired_limit: int = 20,
    ) -> tuple[int, CompanySearchPage]:
        """
        Lightweight coverage estimate for auto-routing.

        Returns:
            estimated_count: bounded count estimate using only indexed filters
            sample_page: first page sample for quality/freshness checks
        """
        sample_limit = max(5, min(desired_limit, 25))
        sample_page = cls.search(
            db=db,
            query=query,
            domain=domain,
            country=country,
            industry=industry,
            page=1,
            limit=sample_limit,
            sort_by="updated_at",
        )
        # Bound counting effort by capping estimate at desired_limit*4.
        estimate_cap = max(50, desired_limit * 4)
        estimated_count = min(sample_page.total, estimate_cap)
        return estimated_count, sample_page

    # ── Canonical fallback ────────────────────────────────────────────────────

    @classmethod
    def _canonical_fallback(
        cls,
        db: Session,
        query: str | None,
        country: str | None,
        industry: str | None,
        sort_by: str,
        page: int,
        limit: int,
    ) -> CompanySearchPage:
        """
        Simple fallback to canonical Company table when read model is unpopulated.
        Returns results in CompanySearchPage format with used_read_model=False.
        """
        from app.models.company import Company
        from app.models.score import CompanyScore

        q = (
            db.query(Company, CompanyScore.score)
            .outerjoin(CompanyScore, CompanyScore.company_id == Company.id)
        )
        if query:
            q = q.filter(Company.name.ilike(f"%{query}%"))
        if country:
            q = q.filter(Company.country.ilike(f"%{country}%"))
        if industry:
            q = q.filter(Company.industry.ilike(f"%{industry}%"))

        if sort_by == "score":
            q = q.order_by(CompanyScore.score.desc().nullslast())
        elif sort_by == "name":
            q = q.order_by(Company.name.asc())
        else:
            q = q.order_by(Company.created_at.desc())

        total = q.count()
        offset = (page - 1) * limit
        rows = q.offset(offset).limit(limit).all()

        items = [
            CompanySearchResult(
                company_id=company.id,
                display_name=company.name,
                domain=company.domain,
                website=company.website,
                location=", ".join(
                    p for p in [company.city, company.country] if p
                ) or None,
                country=company.country,
                industry=company.industry,
                employee_range=company.company_size,
                score=score,
                has_verified_email=False,
                verified_email_count=0,
                has_verified_phone=False,
                verified_phone_count=0,
                has_valid_social=False,
                verification_score=None,
                signals_count=0,
                source_count=0,
                last_discovered_at=None,
                last_verified_at=None,
                updated_at=company.created_at or datetime.utcnow(),
            )
            for company, score in rows
        ]

        return CompanySearchPage(
            items=items,
            total=total,
            page=page,
            limit=limit,
            query=query,
            used_read_model=False,
        )


# ── Helpers ───────────────────────────────────────────────────────────────────


def _apply_sort(q: Any, sort_by: str) -> Any:
    from sqlalchemy import nullslast

    if sort_by == "score":
        return q.order_by(
            CompanyReadModel.score.desc().nullslast()
        )
    if sort_by == "name":
        return q.order_by(CompanyReadModel.display_name.asc())
    if sort_by == "verified":
        return q.order_by(
            CompanyReadModel.has_verified_email.desc(),
            CompanyReadModel.score.desc().nullslast(),
        )
    # Default: most recently projected
    return q.order_by(CompanyReadModel.updated_at.desc())


def _to_result(row: CompanyReadModel) -> CompanySearchResult:
    return CompanySearchResult(
        company_id=row.company_id,
        display_name=row.display_name,
        domain=row.domain,
        website=row.website,
        location=row.location,
        country=row.country,
        industry=row.industry,
        employee_range=row.employee_range,
        score=row.score,
        has_verified_email=row.has_verified_email,
        verified_email_count=row.verified_email_count,
        has_verified_phone=row.has_verified_phone,
        verified_phone_count=row.verified_phone_count,
        has_valid_social=row.has_valid_social,
        verification_score=row.verification_score,
        signals_count=row.signals_count,
        source_count=row.source_count,
        last_discovered_at=row.last_discovered_at,
        last_verified_at=row.last_verified_at,
        updated_at=row.updated_at,
    )
