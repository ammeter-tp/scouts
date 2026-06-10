"""
Discovery management API.

Separate from search_v2.py — focused on job management, not search initiation.

Endpoints:
  GET  /discovery/jobs                — list user's jobs
  GET  /discovery/jobs/{job_id}       — full job detail with sources
  POST /discovery/jobs/{job_id}/retry — re-dispatch stuck/failed job
  GET  /discovery/sources             — source registry (available adapters)
  POST /discovery/sources/sync        — sync adapter registry to DB (admin)
"""
import logging
import uuid

from fastapi import APIRouter, Depends, Query, Request, status
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.core.rate_limit import limiter
from app.db.session import get_db
from app.discovery.schemas.job import (
    DiscoveryJobProgressResponse,
    DiscoveryJobResponse,
    DiscoveryJobSourceResponse,
)
from app.discovery.schemas.search import SourceRegistryResponse
from app.discovery.services.discovery_service import DiscoveryService
from app.discovery.services.orchestrator import DiscoveryOrchestrator
from app.models.user import User

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/discovery", tags=["discovery"])
_discovery_service = DiscoveryService()
_orchestrator = DiscoveryOrchestrator()


# ── Job management ────────────────────────────────────────────────────────────


@router.get(
    "/jobs",
    response_model=list[DiscoveryJobProgressResponse],
    summary="List current user's discovery jobs",
)
def list_jobs(
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=20, ge=1, le=100),
    status_filter: str | None = Query(default=None, alias="status"),
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> list[DiscoveryJobProgressResponse]:
    return _discovery_service.get_user_jobs(db, user.id, page, limit, status_filter)


@router.get(
    "/jobs/{job_id}",
    response_model=DiscoveryJobResponse,
    summary="Full discovery job detail (includes per-source breakdown)",
)
def get_job_detail(
    job_id: uuid.UUID,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DiscoveryJobResponse:
    job = _discovery_service.get_job(db, job_id, user.id)

    sources = [
        DiscoveryJobSourceResponse(
            id=js.id,
            source_id=js.source_id,
            status=js.status,
            retry_count=js.retry_count,
            max_retries=js.max_retries,
            max_results=js.max_results,
            raw_result_count=js.raw_result_count,
            normalized_result_count=js.normalized_result_count,
            error_code=js.error_code,
            error_message=js.error_message,
            fetch_duration_ms=js.fetch_duration_ms,
            parse_duration_ms=js.parse_duration_ms,
            queued_at=js.queued_at,
            started_at=js.started_at,
            completed_at=js.completed_at,
        )
        for js in job.job_sources
    ]

    return DiscoveryJobResponse(
        id=job.id,
        status=job.status,
        priority=job.priority,
        total_sources=job.total_sources,
        completed_sources=job.completed_sources,
        failed_sources=job.failed_sources,
        result_count=job.result_count,
        normalized_count=job.normalized_count,
        max_total_results=job.max_total_results,
        timeout_seconds=job.timeout_seconds,
        search_params=job.search_params,
        trace_id=job.trace_id,
        error_message=job.error_message,
        started_at=job.started_at,
        completed_at=job.completed_at,
        created_at=job.created_at,
        updated_at=job.updated_at,
        sources=sources,
    )


@router.post(
    "/jobs/{job_id}/retry",
    response_model=DiscoveryJobProgressResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Re-dispatch a stuck or failed job",
)
@limiter.limit("5/minute")
def retry_job(
    request: Request,
    job_id: uuid.UUID,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DiscoveryJobProgressResponse:
    # Verify ownership
    job = _discovery_service.get_job(db, job_id, user.id)

    retryable_statuses = {"stuck", "failed", "partial"}
    if job.status not in retryable_statuses:
        from fastapi import HTTPException
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Job {job_id} has status '{job.status}' which is not retryable. "
                   f"Retryable statuses: {sorted(retryable_statuses)}",
        )

    dispatched = _orchestrator.recover_stuck_job(db, job_id)
    db.refresh(job)

    logger.info("job retry: job_id=%s user=%s dispatched=%d", job_id, user.id, dispatched)

    return DiscoveryJobProgressResponse(
        job_id=job.id,
        status=job.status,
        total_sources=job.total_sources,
        completed_sources=job.completed_sources,
        failed_sources=job.failed_sources,
        result_count=job.result_count,
        progress_pct=_discovery_service._compute_progress(job),
        started_at=job.started_at,
        completed_at=job.completed_at,
        created_at=job.created_at,
    )


# ── Source registry ───────────────────────────────────────────────────────────


@router.get(
    "/sources",
    response_model=SourceRegistryResponse,
    summary="List all registered source adapters with capabilities",
)
def list_sources(
    user: User = Depends(current_user),
) -> SourceRegistryResponse:
    return _discovery_service.get_source_registry()


@router.post(
    "/sources/sync",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Sync adapter registry to DB discovery_sources table",
    description="Admin operation. Re-runs on every startup automatically.",
)
def sync_sources(
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> None:
    _discovery_service.sync_sources_to_db(db)
    logger.info("sources synced to DB by user %s", user.id)
