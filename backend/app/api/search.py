from fastapi import APIRouter, Depends, Request
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.core.rate_limit import limiter
from app.db.session import get_db
from app.models.user import User
from app.schemas.search import SearchCreateResponse, SearchRequest, SearchResultsResponse
from app.services.search_service import create_search, get_search_results

router = APIRouter(prefix="/search", tags=["search"])


@router.post("", response_model=SearchCreateResponse, status_code=202)
@limiter.limit("10/minute")
def start_search(
    request: Request,
    body: SearchRequest,
    user: User = Depends(current_user),
):
    params = body.model_dump(exclude_none=True)
    search_id = create_search(params)
    return SearchCreateResponse(search_id=search_id, status="pending")


@router.get("/{search_id}/results", response_model=SearchResultsResponse)
def search_results(
    search_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    return get_search_results(search_id, db)
