"""
Search v2 — split between Database Search and Discovery Search.

Database Search:  POST /search/database
  - Queries existing companies in DB.
  - Synchronous, instant response.
  - Uses existing company_service filters.

Discovery Search: POST /search/discovery
  - Creates a DiscoveryJob and fans out to source adapters.
  - Asynchronous — returns job_id immediately.
  - Poll GET /search/discovery/{job_id} for status.
  - Retrieve results via GET /search/discovery/{job_id}/results.

These routes coexist with the legacy POST /search endpoint without conflict.
"""
import logging
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.core.config import settings
from app.core.rate_limit import limiter
from app.db.session import get_db
from app.discovery.schemas.job import (
    DiscoveryJobCreate,
    DiscoveryJobProgressResponse,
    DiscoveryJobResultsPage,
)
from app.discovery.schemas.search import (
    AutoSearchRequest,
    AutoSearchResponse,
    DatabaseSearchRequest,
    DatabaseSearchResponse,
    DatabaseSearchResultItem,
    DiscoverySearchLaunchResponse,
    DiscoverySearchRequest,
)
from app.discovery.services.discovery_service import DiscoveryService
from app.models.user import User
from app.read_models.search_service import ReadModelSearchService
from app.search.intelligence.query_normalizer import QueryNormalizationService
from app.search.intelligence.strategy_service import SearchStrategyService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/search", tags=["search-v2"])
_discovery_service = DiscoveryService()


# ── Database search ───────────────────────────────────────────────────────────


@router.post(
    "/database",
    response_model=DatabaseSearchResponse,
    summary="Search existing companies in database",
    description=(
        "Synchronous search over already-discovered companies. "
        "No crawling or data acquisition — pure DB query with filters."
    ),
)
@limiter.limit("30/minute")
def database_search(
    request: Request,
    body: DatabaseSearchRequest,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DatabaseSearchResponse:
    """
    Search existing companies via the denormalized read model (company_read_models).
    Falls back to canonical tables if read model is unpopulated.
    """
    page = ReadModelSearchService.search(
        db=db,
        query=body.query,
        domain=body.domain,
        country=body.country,
        industry=body.industry,
        score_min=body.score_min,
        score_max=body.score_max,
        has_verified_email=body.has_verified_email,
        has_verified_phone=body.has_verified_phone,
        sort_by=body.sort_by,
        page=body.page,
        limit=body.limit,
    )

    items = [
        DatabaseSearchResultItem(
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
            verified_phone_count=r.verified_phone_count,
            has_valid_social=r.has_valid_social,
            verification_score=r.verification_score,
            signals_count=r.signals_count,
            source_count=r.source_count,
            last_discovered_at=r.last_discovered_at.isoformat() if r.last_discovered_at else None,
            last_verified_at=r.last_verified_at.isoformat() if r.last_verified_at else None,
            updated_at=r.updated_at.isoformat(),
        )
        for r in page.items
    ]

    logger.info(
        "database_search: query=%r total=%d used_read_model=%s",
        body.query, page.total, page.used_read_model,
    )

    return DatabaseSearchResponse(
        mode="database",
        items=items,
        total=page.total,
        page=page.page,
        limit=page.limit,
        query=body.query,
        used_read_model=page.used_read_model,
    )


# ── Discovery search ──────────────────────────────────────────────────────────


@router.post(
    "/discovery",
    response_model=DiscoverySearchLaunchResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Launch a discovery job across source adapters",
    description=(
        "Asynchronous. Creates a DiscoveryJob and fans out to configured source adapters. "
        "Returns job_id immediately. "
        "Poll GET /search/discovery/{job_id} for progress. "
        "Retrieve results via GET /search/discovery/{job_id}/results."
    ),
)
@limiter.limit("10/minute")
def launch_discovery(
    request: Request,
    body: DiscoverySearchRequest,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DiscoverySearchLaunchResponse:
    job_create = DiscoveryJobCreate(
        query=body.query,
        industry=body.industry,
        country=body.country,
        city=body.city,
        company_size=body.company_size,
        max_results=body.max_results,
        max_pages=body.max_pages,
        priority=body.priority,
        source_ids=body.source_ids,
        source_specific=body.source_specific,
        timeout_seconds=body.timeout_seconds,
    )

    job = _discovery_service.create_job(db, user.id, job_create)

    # Dispatch fan-out via Celery (async, non-blocking)
    try:
        from app.discovery.workers.discovery_tasks import start_discovery_job
        from app.core.queues import Q_DISCOVERY
        start_discovery_job.apply_async(
            kwargs={"job_id": str(job.id)},
            queue=Q_DISCOVERY,
        )
    except Exception as e:
        logger.error(
            "Failed to dispatch start_discovery_job for job=%s: %s", job.id, e
        )
        # Job remains PENDING — watchdog or manual re-trigger will pick it up

    logger.info(
        "discovery_search launched: job_id=%s user=%s sources=%d query=%r",
        job.id, user.id, job.total_sources, body.query,
    )

    return DiscoverySearchLaunchResponse(
        mode="discovery",
        job_id=job.id,
        status=job.status,
        total_sources=job.total_sources,
        message=(
            f"Discovery job created with {job.total_sources} source(s). "
            f"Poll GET /search/discovery/{job.id} for progress."
        ),
    )


@router.post(
    "/auto",
    response_model=AutoSearchResponse,
    summary="Intelligent search with deterministic auto routing",
)
@limiter.limit("20/minute")
def intelligent_search(
    request: Request,
    body: AutoSearchRequest,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> AutoSearchResponse:
    if body.mode == "auto" and not settings.SEARCH_AUTO_MODE_ENABLED:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Auto mode is disabled by configuration.",
        )

    structured = QueryNormalizationService.interpret(
        body.query,
        industry=body.industry,
        country=body.country,
        city=body.city,
        company_size=body.company_size,
        desired_limit=body.limit,
        has_verified_email=body.has_verified_email,
        has_verified_phone=body.has_verified_phone,
    )
    plan = SearchStrategyService.build_plan(
        db,
        mode=body.mode,
        query=structured,
        explicit_sources=body.source_ids,
    )

    logger.info(
        "query_intelligence plan mode=%s outcome=%s normalized=%r sources=%s budget=%s coverage=%s",
        body.mode,
        plan.strategy_outcome,
        plan.normalized_query.normalized_text,
        [s.source_id for s in plan.source_plan],
        plan.budget.total_budget if plan.budget else None,
        plan.coverage.estimated_count if plan.coverage else None,
    )

    # Database phase (when enabled)
    db_page = None
    items: list[DatabaseSearchResultItem] = []
    if plan.database_phase.enabled:
        db_page = ReadModelSearchService.search(
            db=db,
            query=body.query,
            domain=body.domain,
            country=body.country,
            industry=body.industry,
            has_verified_email=body.has_verified_email,
            has_verified_phone=body.has_verified_phone,
            page=body.page,
            limit=body.limit,
            sort_by="updated_at",
        )
        items = [
            DatabaseSearchResultItem(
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
                verified_phone_count=r.verified_phone_count,
                has_valid_social=r.has_valid_social,
                verification_score=r.verification_score,
                signals_count=r.signals_count,
                source_count=r.source_count,
                last_discovered_at=r.last_discovered_at.isoformat() if r.last_discovered_at else None,
                last_verified_at=r.last_verified_at.isoformat() if r.last_verified_at else None,
                updated_at=r.updated_at.isoformat(),
            )
            for r in db_page.items
        ]

    should_start_discovery = plan.discovery_phase.enabled
    if should_start_discovery and plan.strategy_outcome in ("DATABASE_THEN_DISCOVERY", "DATABASE_WITH_DISCOVERY_FALLBACK"):
        current_total = db_page.total if db_page is not None else 0
        threshold = plan.database_phase.min_acceptable_results
        should_start_discovery = current_total < threshold
        logger.info(
            "query_intelligence fallback_check outcome=%s db_total=%d threshold=%d trigger=%s",
            plan.strategy_outcome,
            current_total,
            threshold,
            should_start_discovery,
        )

    discovery_job_id = None
    if should_start_discovery:
        if not plan.discovery_phase.source_ids:
            logger.warning("query_intelligence no_discovery_sources_available")
        else:
            source_specific = {
                sid: {"budget_hint": budget}
                for sid, budget in plan.discovery_phase.source_budgets.items()
            }
            job_create = DiscoveryJobCreate(
                query=body.query,
                industry=body.industry,
                country=body.country,
                city=body.city,
                company_size=body.company_size,
                max_results=plan.discovery_phase.max_results,
                max_pages=plan.discovery_phase.max_pages,
                priority=5,
                source_ids=plan.discovery_phase.source_ids,
                source_budgets=plan.discovery_phase.source_budgets,
                source_specific=source_specific,
                timeout_seconds=body.timeout_seconds,
            )
            job = _discovery_service.create_job(db, user.id, job_create)
            discovery_job_id = job.id
            try:
                from app.core.queues import Q_DISCOVERY
                from app.discovery.workers.discovery_tasks import start_discovery_job

                start_discovery_job.apply_async(
                    kwargs={"job_id": str(job.id)},
                    queue=Q_DISCOVERY,
                )
            except Exception as e:
                logger.error("query_intelligence dispatch_failed job=%s error=%s", job.id, e)

    selected_mode = "database"
    if plan.strategy_outcome == "DISCOVERY_ONLY":
        selected_mode = "discovery"
    elif plan.strategy_outcome in ("DATABASE_THEN_DISCOVERY", "DATABASE_WITH_DISCOVERY_FALLBACK"):
        selected_mode = "hybrid"

    return AutoSearchResponse(
        selected_mode=selected_mode,
        strategy_outcome=plan.strategy_outcome,
        items=items,
        total=db_page.total if db_page else 0,
        page=body.page,
        limit=body.limit,
        used_read_model=db_page.used_read_model if db_page else True,
        discovery_started=discovery_job_id is not None,
        discovery_job_id=discovery_job_id,
        plan={
            "selected_mode": plan.selected_mode,
            "strategy_outcome": plan.strategy_outcome,
            "reasoning": plan.reasoning,
            "selected_sources": [s.source_id for s in plan.source_plan],
            "budget_total": plan.budget.total_budget if plan.budget else None,
            "coverage_estimated_count": plan.coverage.estimated_count if plan.coverage else None,
            "coverage_threshold": plan.coverage.threshold_count if plan.coverage else None,
        },
    )


@router.get(
    "/discovery/{job_id}",
    response_model=DiscoveryJobProgressResponse,
    summary="Poll discovery job progress",
)
def get_discovery_job_status(
    job_id: uuid.UUID,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DiscoveryJobProgressResponse:
    return _discovery_service.get_job_progress(db, job_id, user.id)


@router.get(
    "/discovery/{job_id}/results",
    response_model=DiscoveryJobResultsPage,
    summary="Retrieve discovery job results (paginated)",
    description=(
        "Returns discovered candidates as they become available. "
        "Results are accessible before job completes (partial results supported). "
        "Paginate with page/limit query params."
    ),
)
def get_discovery_job_results(
    job_id: uuid.UUID,
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=20, ge=1, le=100),
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DiscoveryJobResultsPage:
    return _discovery_service.get_job_results(db, job_id, user.id, page, limit)


@router.delete(
    "/discovery/{job_id}",
    response_model=DiscoveryJobProgressResponse,
    summary="Cancel a running discovery job",
)
def cancel_discovery_job(
    job_id: uuid.UUID,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DiscoveryJobProgressResponse:
    return _discovery_service.cancel_job(db, job_id, user.id)
