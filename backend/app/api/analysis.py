import json

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.db.session import get_db
from app.models.analysis import CompanyAnalysis
from app.models.company import Company
from app.models.user import User
from app.services.analysis_service import get_error, get_status, set_status

router = APIRouter(prefix="/companies", tags=["analysis"])


class AnalysisStatusResponse(BaseModel):
    company_id: int
    status: str
    summary: str | None = None
    pain_points: list[str] = []
    opportunities: list[str] = []
    error: str | None = None


@router.post("/{company_id}/analysis", status_code=202)
def start_analysis(
    company_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    company = db.query(Company).filter(Company.id == company_id).first()
    if not company:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Company not found")

    # If analysis already exists → return it immediately without re-running
    existing = db.query(CompanyAnalysis).filter(CompanyAnalysis.company_id == company_id).first()
    if existing:
        return {
            "company_id": company_id,
            "status": "completed",
            "message": "Analysis already exists. Use GET to retrieve it.",
        }

    current = get_status(company_id)
    if current in ("pending", "running"):
        return {"company_id": company_id, "status": current, "message": "Already in progress"}

    set_status(company_id, "pending")
    from app.workers.analysis_tasks import analysis_job
    analysis_job.delay(company_id)

    return {"company_id": company_id, "status": "started"}


@router.get("/{company_id}/analysis", response_model=AnalysisStatusResponse)
def get_analysis(
    company_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    company = db.query(Company).filter(Company.id == company_id).first()
    if not company:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Company not found")

    record = db.query(CompanyAnalysis).filter(CompanyAnalysis.company_id == company_id).first()

    if record:
        pain_points: list[str] = []
        opportunities: list[str] = []
        try:
            pain_points = json.loads(record.pain_points or "[]")
        except (json.JSONDecodeError, TypeError):
            pain_points = [record.pain_points] if record.pain_points else []
        try:
            opportunities = json.loads(record.opportunities or "[]")
        except (json.JSONDecodeError, TypeError):
            opportunities = [record.opportunities] if record.opportunities else []

        return AnalysisStatusResponse(
            company_id=company_id,
            status="completed",
            summary=record.summary,
            pain_points=pain_points,
            opportunities=opportunities,
        )

    redis_status = get_status(company_id)
    error = get_error(company_id) if redis_status == "failed" else None

    return AnalysisStatusResponse(
        company_id=company_id,
        status=redis_status,
        error=error,
    )
