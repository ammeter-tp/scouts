from fastapi import HTTPException, status
from sqlalchemy import exists, select
from sqlalchemy.orm import Session, joinedload

from app.models.company import Company
from app.models.contact import Contact
from app.models.score import CompanyScore
from app.schemas.company import CompanyDetail, CompanyListItem, CompanyListResponse


def get_companies(
    db: Session,
    page: int,
    limit: int,
    sort_by: str,
    industry: str | None,
    country: str | None,
    city: str | None,
    company_size: str | None,
    has_email: bool | None,
    has_phone: bool | None,
    has_linkedin: bool | None,
    score_min: int | None,
) -> CompanyListResponse:
    # Always outerjoin CompanyScore so we can filter and read score in one pass
    query = (
        db.query(Company, CompanyScore.score)
        .outerjoin(CompanyScore, CompanyScore.company_id == Company.id)
    )

    # --- Filters ---
    if industry:
        query = query.filter(Company.industry.ilike(f"%{industry}%"))
    if country:
        query = query.filter(Company.country.ilike(f"%{country}%"))
    if city:
        query = query.filter(Company.city.ilike(f"%{city}%"))
    if company_size:
        query = query.filter(Company.company_size == company_size)
    if has_linkedin is True:
        query = query.filter(Company.linkedin_url.isnot(None))
    if has_email is True:
        query = query.filter(
            exists(select(Contact.id).where(
                Contact.company_id == Company.id,
                Contact.email.isnot(None),
            ))
        )
    if has_phone is True:
        query = query.filter(
            exists(select(Contact.id).where(
                Contact.company_id == Company.id,
                Contact.phone.isnot(None),
            ))
        )
    if score_min is not None:
        query = query.filter(CompanyScore.score >= score_min)

    # --- Sorting ---
    if sort_by == "score":
        query = query.order_by(CompanyScore.score.desc().nullslast())
    elif sort_by == "name":
        query = query.order_by(Company.name.asc())
    else:
        query = query.order_by(Company.created_at.desc())

    total = query.count()

    offset = (page - 1) * limit
    rows = query.offset(offset).limit(limit).all()

    items = [
        CompanyListItem(
            id=company.id,
            name=company.name,
            domain=company.domain,
            website=company.website,
            industry=company.industry,
            country=company.country,
            city=company.city,
            company_size=company.company_size,
            linkedin_url=company.linkedin_url,
            status=company.status,
            created_at=company.created_at,
            score=score,
        )
        for company, score in rows
    ]

    return CompanyListResponse(items=items, total=total, page=page, limit=limit)


def get_company_by_id(db: Session, company_id: int) -> CompanyDetail:
    company = (
        db.query(Company)
        .options(
            joinedload(Company.contacts),
            joinedload(Company.signals),
            joinedload(Company.score),
            joinedload(Company.analysis),
        )
        .filter(Company.id == company_id)
        .first()
    )

    if not company:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Company {company_id} not found",
        )

    return CompanyDetail.model_validate(company)
