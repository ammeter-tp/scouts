from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.db.session import get_db
from app.models.user import User
from app.schemas.lead_list import (
    LeadListAddCompanyRequest,
    LeadListCreateRequest,
    LeadListDetailResponse,
    LeadListResponse,
)
from app.services import lead_list_service

router = APIRouter(prefix="/lists", tags=["lists"])


@router.post("", response_model=LeadListResponse, status_code=201)
def create_list(
    body: LeadListCreateRequest,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    return lead_list_service.create_list(db, user.id, body.name)


@router.get("", response_model=list[LeadListResponse])
def get_lists(
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    return lead_list_service.get_lists(db, user.id)


@router.get("/{list_id}", response_model=LeadListDetailResponse)
def get_list(
    list_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    return lead_list_service.get_list_detail(db, list_id, user.id)


@router.post("/{list_id}/companies", status_code=200)
def add_company(
    list_id: int,
    body: LeadListAddCompanyRequest,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    return lead_list_service.add_company(db, list_id, body.company_id, user.id)


@router.delete("/{list_id}/companies/{company_id}", status_code=200)
def remove_company(
    list_id: int,
    company_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    return lead_list_service.remove_company(db, list_id, company_id, user.id)
