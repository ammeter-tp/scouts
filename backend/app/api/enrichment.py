from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.core.rate_limit import limiter
from app.db.session import get_db
from app.models.company import Company
from app.models.user import User

router = APIRouter(prefix="/companies", tags=["enrichment"])


@router.post("/{company_id}/enrich", status_code=202)
@limiter.limit("10/minute")
def enrich_company(
    request: Request,
    company_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    company = db.query(Company).filter(Company.id == company_id).first()
    if not company:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Company not found")
    if not company.website:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Company has no website — cannot enrich",
        )

    from app.workers.enrichment_tasks import enrichment_job
    enrichment_job.delay(company_id)

    return {"company_id": company_id, "status": "started"}
