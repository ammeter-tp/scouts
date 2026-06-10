import json
import uuid

import redis as redis_lib
from fastapi import HTTPException, status
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.company import Company
from app.schemas.company import CompanyListItem
from app.schemas.search import SearchResultsResponse

# Redis key helpers
_STATUS_KEY = "search:status:{}"    # → pending | running | completed | failed
_IDS_KEY = "search:ids:{}"          # → JSON list of company_ids
_TTL = 60 * 60 * 24                 # 24 h


def _redis() -> redis_lib.Redis:
    return redis_lib.from_url(settings.REDIS_URL, decode_responses=True)


# --- called from API ---

def create_search(params: dict) -> str:
    """Create a new search job, store initial state in Redis, return search_id."""
    search_id = str(uuid.uuid4())
    r = _redis()
    r.set(_STATUS_KEY.format(search_id), "pending", ex=_TTL)
    r.delete(_IDS_KEY.format(search_id))

    # Import here to avoid circular import at module load time
    from app.workers.search_tasks import search_job
    search_job.delay(search_id, params)

    return search_id


def get_search_results(search_id: str, db: Session) -> SearchResultsResponse:
    r = _redis()
    status_val = r.get(_STATUS_KEY.format(search_id))

    if status_val is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Search {search_id} not found",
        )

    raw_ids = r.get(_IDS_KEY.format(search_id))
    company_ids: list[int] = json.loads(raw_ids) if raw_ids else []

    items: list[CompanyListItem] = []
    if company_ids:
        companies = db.query(Company).filter(Company.id.in_(company_ids)).all()
        id_order = {cid: i for i, cid in enumerate(company_ids)}
        companies.sort(key=lambda c: id_order.get(c.id, 0))

        for c in companies:
            score_val = c.score.score if c.score else None
            items.append(CompanyListItem(
                id=c.id,
                name=c.name,
                domain=c.domain,
                website=c.website,
                industry=c.industry,
                country=c.country,
                city=c.city,
                company_size=c.company_size,
                linkedin_url=c.linkedin_url,
                status=c.status,
                created_at=c.created_at,
                score=score_val,
            ))

    return SearchResultsResponse(
        search_id=search_id,
        status=status_val,
        items=items,
        total=len(items),
    )


# --- called from Celery worker ---

def set_status(search_id: str, value: str) -> None:
    _redis().set(_STATUS_KEY.format(search_id), value, ex=_TTL)


def store_company_ids(search_id: str, company_ids: list[int]) -> None:
    r = _redis()
    r.set(_IDS_KEY.format(search_id), json.dumps(company_ids), ex=_TTL)


def save_companies(db: Session, raw_companies: list) -> list[int]:
    """
    Normalise, deduplicate by domain, and upsert companies.
    Returns list of saved company_ids (in insertion order).
    """
    saved_ids: list[int] = []

    for raw in raw_companies:
        domain = _normalize_domain(raw.domain)

        if domain:
            existing = db.query(Company).filter(Company.domain == domain).first()
            if existing:
                saved_ids.append(existing.id)
                continue

        company = Company(
            name=raw.name,
            domain=domain,
            website=raw.website,
            description=raw.description,
            industry=raw.industry,
            country=raw.country,
            city=raw.city,
            company_size=raw.company_size,
            linkedin_url=raw.linkedin_url,
            status="new",
        )
        db.add(company)
        db.flush()  # get id without committing yet
        saved_ids.append(company.id)

    db.commit()
    return saved_ids


def _normalize_domain(raw: str | None) -> str | None:
    if not raw:
        return None
    domain = raw.lower().strip()
    # strip protocol and www
    for prefix in ("https://", "http://", "www."):
        if domain.startswith(prefix):
            domain = domain[len(prefix):]
    # strip path
    domain = domain.split("/")[0].strip()
    return domain or None
