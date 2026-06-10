from fastapi import HTTPException, status
from sqlalchemy.orm import Session

from app.models.company import Company
from app.models.lead_list import LeadList, LeadListCompany
from app.models.score import CompanyScore
from app.schemas.lead_list import (
    CompanyInListResponse,
    LeadListDetailResponse,
    LeadListResponse,
)


# ── helpers ───────────────────────────────────────────────────────

def _get_list_or_404(db: Session, list_id: int, user_id: int) -> LeadList:
    lead_list = (
        db.query(LeadList)
        .filter(LeadList.id == list_id, LeadList.user_id == user_id)
        .first()
    )
    if not lead_list:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="List not found",
        )
    return lead_list


# ── service functions ─────────────────────────────────────────────

def create_list(db: Session, user_id: int, name: str) -> LeadListResponse:
    lead_list = LeadList(user_id=user_id, name=name)
    db.add(lead_list)
    db.commit()
    db.refresh(lead_list)
    return LeadListResponse(
        id=lead_list.id,
        name=lead_list.name,
        created_at=lead_list.created_at,
        companies_count=0,
    )


def get_lists(db: Session, user_id: int) -> list[LeadListResponse]:
    lead_lists = db.query(LeadList).filter(LeadList.user_id == user_id).all()
    result = []
    for ll in lead_lists:
        count = (
            db.query(LeadListCompany)
            .filter(LeadListCompany.list_id == ll.id)
            .count()
        )
        result.append(
            LeadListResponse(
                id=ll.id,
                name=ll.name,
                created_at=ll.created_at,
                companies_count=count,
            )
        )
    return result


def get_list_detail(db: Session, list_id: int, user_id: int) -> LeadListDetailResponse:
    lead_list = _get_list_or_404(db, list_id, user_id)

    # Fetch companies with their scores in one query
    rows = (
        db.query(Company, CompanyScore.score)
        .join(LeadListCompany, LeadListCompany.company_id == Company.id)
        .outerjoin(CompanyScore, CompanyScore.company_id == Company.id)
        .filter(LeadListCompany.list_id == list_id)
        .all()
    )

    companies = [
        CompanyInListResponse(
            id=company.id,
            name=company.name,
            website=company.website,
            industry=company.industry,
            country=company.country,
            city=company.city,
            score=score,
        )
        for company, score in rows
    ]

    return LeadListDetailResponse(
        id=lead_list.id,
        name=lead_list.name,
        created_at=lead_list.created_at,
        companies=companies,
    )


def add_company(db: Session, list_id: int, company_id: int, user_id: int) -> dict:
    _get_list_or_404(db, list_id, user_id)

    company = db.query(Company).filter(Company.id == company_id).first()
    if not company:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Company not found",
        )

    existing = (
        db.query(LeadListCompany)
        .filter(
            LeadListCompany.list_id == list_id,
            LeadListCompany.company_id == company_id,
        )
        .first()
    )
    if not existing:
        db.add(LeadListCompany(list_id=list_id, company_id=company_id))
        db.commit()

    return {"list_id": list_id, "company_id": company_id, "status": "ok"}


def remove_company(db: Session, list_id: int, company_id: int, user_id: int) -> dict:
    _get_list_or_404(db, list_id, user_id)

    entry = (
        db.query(LeadListCompany)
        .filter(
            LeadListCompany.list_id == list_id,
            LeadListCompany.company_id == company_id,
        )
        .first()
    )
    if entry:
        db.delete(entry)
        db.commit()

    return {"list_id": list_id, "company_id": company_id, "status": "removed"}
