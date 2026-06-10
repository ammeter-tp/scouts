"""
Companies API

GET /companies       — list/search companies (uses read model for speed)
GET /companies/{id}  — full company detail (uses canonical tables for completeness)

Design:
  - The list endpoint queries company_read_models for fast, denormalized results.
    Falls back to canonical tables if read model is unpopulated.
  - The detail endpoint still queries canonical Company + related tables (contacts,
    signals, score, analysis) for full fidelity.
  - This separation keeps the hot listing path fast without sacrificing detail page
    completeness.
"""
import logging
from typing import Literal

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.db.session import get_db
from app.models.user import User
from app.read_models.search_service import CompanySearchResult, ReadModelSearchService
from app.schemas.company import CompanyDetail
from app.services.company_service import get_company_by_id

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/companies", tags=["companies"])


# ── Listing response schema ───────────────────────────────────────────────────


class CompanyListItemV2(BaseModel):
    """
    Serving-layer company list item — sourced from read model.
    Richer than the original CompanyListItem (includes verification fields).
    """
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
    source_count: int
    verification_score: float | None


class CompanyListResponseV2(BaseModel):
    items: list[CompanyListItemV2]
    total: int
    page: int
    limit: int


# ── Endpoints ─────────────────────────────────────────────────────────────────


@router.get("", response_model=CompanyListResponseV2)
def list_companies(
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=20, ge=1, le=100),
    sort_by: Literal["score", "name", "updated_at", "verified"] = Query(default="updated_at"),
    query: str | None = Query(default=None, max_length=300),
    industry: str | None = Query(default=None),
    country: str | None = Query(default=None),
    domain: str | None = Query(default=None),
    score_min: int | None = Query(default=None, ge=0, le=100),
    has_verified_email: bool | None = Query(default=None),
    has_verified_phone: bool | None = Query(default=None),
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> CompanyListResponseV2:
    """
    List and filter companies.
    Queries the denormalized read model for fast results.
    Falls back to canonical tables if read model is not yet populated.
    """
    result_page = ReadModelSearchService.search(
        db=db,
        query=query,
        domain=domain,
        country=country,
        industry=industry,
        score_min=score_min,
        has_verified_email=has_verified_email,
        has_verified_phone=has_verified_phone,
        sort_by=sort_by,
        page=page,
        limit=limit,
    )

    logger.debug(
        "list_companies: total=%d used_read_model=%s",
        result_page.total, result_page.used_read_model,
    )

    items = [
        CompanyListItemV2(
            company_id=r.company_id,
            display_name=r.display_name,
            domain=r.domain,
            website=r.website,
            location=r.location,
            country=r.country,
            industry=r.industry,
            employee_range=r.employee_range,
            score=r.score,
            has_verified_email=r.has_verified_email,
            verified_email_count=r.verified_email_count,
            has_verified_phone=r.has_verified_phone,
            source_count=r.source_count,
            verification_score=r.verification_score,
        )
        for r in result_page.items
    ]

    return CompanyListResponseV2(
        items=items,
        total=result_page.total,
        page=page,
        limit=limit,
    )


@router.get("/{company_id}", response_model=CompanyDetail)
def get_company(
    company_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> CompanyDetail:
    """
    Full company detail — queries canonical tables for completeness.
    """
    return get_company_by_id(db, company_id)
