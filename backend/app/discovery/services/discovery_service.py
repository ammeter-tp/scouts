"""
DiscoveryService

Thin service layer between API and Orchestrator.
Handles:
- Job creation and validation
- Querying job status and results
- Source registry management
- Cancellation requests
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime

from fastapi import HTTPException, status
from sqlalchemy import func, update
from sqlalchemy.orm import Session, joinedload

from app.discovery.adapters import AdapterFactory
from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
from app.discovery.models.job_result import DiscoveryJobResult
from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
from app.discovery.models.source import DiscoverySource
from app.models.company import Company
from app.models.contact import Contact
from app.models.signal import Signal
from app.discovery.schemas.job import (
    DiscoveryJobCreate,
    DiscoveryJobProgressResponse,
    DiscoveryJobResponse,
    DiscoveryJobResultResponse,
    DiscoveryJobResultsPage,
    DiscoveryJobSourceResponse,
)
from app.discovery.schemas.search import (
    SourceCapabilitiesResponse,
    SourceInfo,
    SourceRegistryResponse,
)

logger = logging.getLogger(__name__)


class DiscoveryService:
    """
    Stateless service — all state lives in DB.
    Each method receives a DB session; no session stored on instance.
    """

    # ── Job creation ──────────────────────────────────────────────────────────

    def create_job(
        self,
        db: Session,
        user_id: int,
        job_create: DiscoveryJobCreate,
    ) -> DiscoveryJob:
        """
        Persist a new DiscoveryJob + DiscoveryJobSource rows.
        Does NOT dispatch Celery tasks — that is Orchestrator's responsibility.
        Returns the created DiscoveryJob with job_sources loaded.
        """
        # Resolve which source adapters to use
        resolved_source_ids = self._resolve_source_ids(db, job_create)
        if not resolved_source_ids:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="No compatible discovery sources available for this query.",
            )

        search_params = {
            "query": job_create.query,
            "industry": job_create.industry,
            "country": job_create.country,
            "city": job_create.city,
            "company_size": job_create.company_size,
            "max_results": job_create.max_results,
            "max_pages": job_create.max_pages,
            "source_specific": job_create.source_specific,
        }

        job = DiscoveryJob(
            user_id=user_id,
            status=DiscoveryJobStatus.PENDING.value,
            search_params=search_params,
            priority=job_create.priority,
            total_sources=len(resolved_source_ids),
            max_total_results=job_create.max_results,
            timeout_seconds=job_create.timeout_seconds,
            trace_id=str(uuid.uuid4()),
        )
        db.add(job)
        db.flush()  # get job.id before creating job_sources

        # Per-source result budget = evenly distribute max_results
        per_source_budget = max(1, job_create.max_results // len(resolved_source_ids))
        explicit_budgets = job_create.source_budgets or {}

        for source_id in resolved_source_ids:
            job_source = DiscoveryJobSource(
                job_id=job.id,
                source_id=source_id,
                status=DiscoveryJobSourceStatus.PENDING.value,
                max_results=max(1, int(explicit_budgets.get(source_id, per_source_budget))),
                max_pages=job_create.max_pages,
                max_retries=self._get_max_retries(source_id),
            )
            db.add(job_source)

        db.commit()
        db.refresh(job)

        logger.info(
            "discovery_job created: job_id=%s user_id=%s sources=%s trace_id=%s",
            job.id, user_id, resolved_source_ids, job.trace_id,
        )
        return job

    # ── Job queries ───────────────────────────────────────────────────────────

    def get_job(self, db: Session, job_id: uuid.UUID, user_id: int) -> DiscoveryJob:
        job = (
            db.query(DiscoveryJob)
            .options(joinedload(DiscoveryJob.job_sources))
            .filter(
                DiscoveryJob.id == job_id,
                DiscoveryJob.user_id == user_id,
            )
            .first()
        )
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Discovery job {job_id} not found.",
            )
        return job

    def get_job_progress(
        self,
        db: Session,
        job_id: uuid.UUID,
        user_id: int,
    ) -> DiscoveryJobProgressResponse:
        job = (
            db.query(DiscoveryJob)
            .filter(
                DiscoveryJob.id == job_id,
                DiscoveryJob.user_id == user_id,
            )
            .first()
        )
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Discovery job {job_id} not found.",
            )

        progress_pct = self._compute_progress(job)
        return DiscoveryJobProgressResponse(
            job_id=job.id,
            status=job.status,
            total_sources=job.total_sources,
            completed_sources=job.completed_sources,
            failed_sources=job.failed_sources,
            active_sources=job.active_sources,
            result_count=job.result_count,
            progress_pct=progress_pct,
            has_partial_results=job.result_count > 0,
            started_at=job.started_at,
            completed_at=job.completed_at,
            created_at=job.created_at,
        )

    def get_job_results(
        self,
        db: Session,
        job_id: uuid.UUID,
        user_id: int,
        page: int = 1,
        limit: int = 20,
    ) -> DiscoveryJobResultsPage:
        # Verify ownership
        job = (
            db.query(DiscoveryJob)
            .filter(
                DiscoveryJob.id == job_id,
                DiscoveryJob.user_id == user_id,
            )
            .first()
        )
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Discovery job {job_id} not found.",
            )

        offset = (page - 1) * limit
        total = (
            db.query(func.count(DiscoveryJobResult.id))
            .filter(DiscoveryJobResult.job_id == job_id)
            .scalar()
        ) or 0

        rows = (
            db.query(DiscoveryJobResult)
            .filter(DiscoveryJobResult.job_id == job_id)
            .order_by(DiscoveryJobResult.created_at.asc())
            .offset(offset)
            .limit(limit)
            .all()
        )
        # Hydrate with canonical/enriched fields when available, then rank by quality.
        hydrated_rows = self._build_hydrated_payloads(db, rows)
        hydrated_rows.sort(key=lambda x: self._result_quality_key(x["candidate"]), reverse=True)
        items = [
            DiscoveryJobResultResponse(
                id=payload["row"].id,
                job_id=payload["row"].job_id,
                job_source_id=payload["row"].job_source_id,
                company_id=payload["row"].company_id,
                source_id=payload["row"].source_id,
                source_record_id=payload["row"].source_record_id,
                normalization_status=payload["row"].normalization_status,
                candidate=payload["candidate"],
                created_at=payload["row"].created_at,
            )
            for payload in hydrated_rows
        ]

        return DiscoveryJobResultsPage(
            job_id=job.id,
            status=job.status,
            items=items,
            total=total,
            page=page,
            limit=limit,
            result_count=job.result_count,
            progress_pct=self._compute_progress(job),
            has_partial_results=job.result_count > 0,
        )

    def _build_hydrated_payloads(
        self,
        db: Session,
        rows: list[DiscoveryJobResult],
    ) -> list[dict]:
        payloads = [
            {
                "row": r,
                "candidate": DiscoveryJobResultResponse.from_orm_row(r).candidate.model_dump(),
            }
            for r in rows
        ]
        company_ids = [r.company_id for r in rows if r.company_id]
        if not company_ids:
            return payloads

        companies = (
            db.query(Company)
            .filter(Company.id.in_(company_ids))
            .all()
        )
        company_by_id = {c.id: c for c in companies}

        contact_rows = (
            db.query(Contact.company_id, Contact.email, Contact.phone)
            .filter(Contact.company_id.in_(company_ids))
            .all()
        )
        signal_rows = (
            db.query(Signal.company_id, Signal.key)
            .filter(Signal.company_id.in_(company_ids))
            .all()
        )
        agg: dict[int, dict[str, int]] = {
            cid: {"email": 0, "phone": 0, "social": 0}
            for cid in company_ids
        }
        for cid, email, phone in contact_rows:
            if email:
                agg[cid]["email"] += 1
            if phone:
                agg[cid]["phone"] += 1
        for cid, key in signal_rows:
            if key in {"has_linkedin", "has_twitter", "has_facebook", "has_instagram"}:
                agg[cid]["social"] += 1

        for payload in payloads:
            row = payload["row"]
            if not row.company_id:
                continue
            company = company_by_id.get(row.company_id)
            if not company:
                continue
            candidate = payload["candidate"]
            candidate["company_name"] = candidate.get("company_name") or company.name
            candidate["domain"] = candidate.get("domain") or company.domain
            candidate["website"] = candidate.get("website") or company.website
            candidate["description"] = candidate.get("description") or company.description
            candidate["industry"] = candidate.get("industry") or company.industry
            candidate["country"] = candidate.get("country") or company.country
            candidate["city"] = candidate.get("city") or company.city
            candidate["employee_count_range"] = (
                candidate.get("employee_count_range") or company.company_size
            )
            candidate["linkedin_url"] = candidate.get("linkedin_url") or company.linkedin_url
            metrics = agg.get(row.company_id, {"email": 0, "phone": 0, "social": 0})
            candidate["email_count"] = metrics["email"]
            candidate["phone_count"] = metrics["phone"]
            candidate["social_count"] = metrics["social"]
            payload["candidate"] = candidate

        return payloads

    @staticmethod
    def _result_quality_key(c: dict) -> tuple[int, float]:
        score = 0
        if c.get("website"):
            score += 10
        if c.get("domain"):
            score += 8
        if c.get("description"):
            score += 8
        if c.get("country") or c.get("city"):
            score += 5
        if c.get("industry"):
            score += 5
        score += min(6, int(c.get("email_count") or 0) * 2)
        score += min(6, int(c.get("phone_count") or 0) * 2)
        score += min(4, int(c.get("social_count") or 0))
        if c.get("source_id") == "duckduckgo_web":
            score -= 6
        confidence = float(c.get("confidence_score") or 0.0)
        return (score, confidence)

    def get_user_jobs(
        self,
        db: Session,
        user_id: int,
        page: int = 1,
        limit: int = 20,
        status_filter: str | None = None,
    ) -> list[DiscoveryJobProgressResponse]:
        query = db.query(DiscoveryJob).filter(DiscoveryJob.user_id == user_id)
        if status_filter:
            query = query.filter(DiscoveryJob.status == status_filter)
        query = query.order_by(DiscoveryJob.created_at.desc())
        offset = (page - 1) * limit
        jobs = query.offset(offset).limit(limit).all()

        return [
            DiscoveryJobProgressResponse(
                job_id=j.id,
                status=j.status,
                total_sources=j.total_sources,
                completed_sources=j.completed_sources,
                failed_sources=j.failed_sources,
                active_sources=j.active_sources,
                result_count=j.result_count,
                progress_pct=self._compute_progress(j),
                has_partial_results=j.result_count > 0,
                started_at=j.started_at,
                completed_at=j.completed_at,
                created_at=j.created_at,
            )
            for j in jobs
        ]

    # ── Cancellation ──────────────────────────────────────────────────────────

    def cancel_job(
        self,
        db: Session,
        job_id: uuid.UUID,
        user_id: int,
    ) -> DiscoveryJobProgressResponse:
        job = (
            db.query(DiscoveryJob)
            .filter(
                DiscoveryJob.id == job_id,
                DiscoveryJob.user_id == user_id,
            )
            .first()
        )
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Discovery job {job_id} not found.",
            )

        terminal_statuses = {
            DiscoveryJobStatus.COMPLETED.value,
            DiscoveryJobStatus.FAILED.value,
            DiscoveryJobStatus.CANCELLED.value,
        }
        if job.status in terminal_statuses:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Job {job_id} is already in terminal status '{job.status}'.",
            )

        # Cancel pending/queued job_sources
        db.execute(
            update(DiscoveryJobSource)
            .where(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status.in_([
                    DiscoveryJobSourceStatus.PENDING.value,
                    DiscoveryJobSourceStatus.QUEUED.value,
                ]),
            )
            .values(
                status=DiscoveryJobSourceStatus.SKIPPED.value,
                completed_at=datetime.utcnow(),
            )
        )

        # Revoke running Celery tasks (fire-and-forget, ignore errors)
        running_sources = (
            db.query(DiscoveryJobSource)
            .filter(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status == DiscoveryJobSourceStatus.RUNNING.value,
                DiscoveryJobSource.celery_task_id.isnot(None),
            )
            .all()
        )
        for js in running_sources:
            self._revoke_celery_task(js.celery_task_id)

        job.status = DiscoveryJobStatus.CANCELLED.value
        job.completed_at = datetime.utcnow()
        db.commit()
        db.refresh(job)

        logger.info("discovery_job cancelled: job_id=%s user_id=%s", job_id, user_id)

        return DiscoveryJobProgressResponse(
            job_id=job.id,
            status=job.status,
            total_sources=job.total_sources,
            completed_sources=job.completed_sources,
            failed_sources=job.failed_sources,
            active_sources=0,
            result_count=job.result_count,
            progress_pct=self._compute_progress(job),
            has_partial_results=job.result_count > 0,
            started_at=job.started_at,
            completed_at=job.completed_at,
            created_at=job.created_at,
        )

    # ── Source registry ───────────────────────────────────────────────────────

    def get_source_registry(self) -> SourceRegistryResponse:
        """
        Returns all registered adapters with their capabilities.
        DB is not involved — reads directly from in-memory adapter registry.
        """
        sources: list[SourceInfo] = []
        for source_id in AdapterFactory.registered_ids():
            try:
                adapter = AdapterFactory.get(source_id)
                meta = adapter.source_metadata
                caps = adapter.capabilities
                sources.append(SourceInfo(
                    source_id=source_id,
                    name=meta.name,
                    source_type=meta.source_type.value,
                    is_enabled=True,
                    homepage=meta.homepage,
                    notes=meta.notes,
                    capabilities=SourceCapabilitiesResponse(
                        supports_keyword_search=caps.supports_keyword_search,
                        supports_filter_by_industry=caps.supports_filter_by_industry,
                        supports_filter_by_country=caps.supports_filter_by_country,
                        supports_filter_by_size=caps.supports_filter_by_size,
                        supports_pagination=caps.supports_pagination,
                        supports_detail_page=caps.supports_detail_page,
                        returns_contact_data=caps.returns_contact_data,
                        max_results_per_query=caps.max_results_per_query,
                        requires_authentication=caps.requires_authentication,
                        requires_browser_rendering=caps.requires_browser_rendering,
                    ),
                ))
            except Exception as e:
                logger.warning("Failed to load adapter %s: %s", source_id, e)

        return SourceRegistryResponse(sources=sources, total=len(sources))

    def sync_sources_to_db(self, db: Session) -> None:
        """
        Upsert registered adapters into discovery_sources table.
        Called on startup to keep DB in sync with code registry.
        """
        for source_id in AdapterFactory.registered_ids():
            try:
                adapter = AdapterFactory.get(source_id)
                meta = adapter.source_metadata

                existing = (
                    db.query(DiscoverySource)
                    .filter(DiscoverySource.source_id == source_id)
                    .first()
                )
                if not existing:
                    db.add(DiscoverySource(
                        source_id=source_id,
                        name=meta.name,
                        source_type=meta.source_type.value,
                        is_enabled=True,
                        config={},
                    ))
                else:
                    existing.name = meta.name
                    existing.source_type = meta.source_type.value
                    existing.updated_at = datetime.utcnow()

            except Exception as e:
                logger.warning("Failed to sync source %s to DB: %s", source_id, e)

        db.commit()

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _resolve_source_ids(
        self,
        db: Session,
        job_create: DiscoveryJobCreate,
    ) -> list[str]:
        """
        Determine which adapters to use.
        If source_ids is specified: validate each is registered and enabled.
        Otherwise: select all enabled adapters from DB that match capabilities.
        """
        registered = set(AdapterFactory.registered_ids())

        if job_create.source_ids:
            # Explicit list — validate each
            resolved: list[str] = []
            for sid in job_create.source_ids:
                if sid not in registered:
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Adapter '{sid}' is not registered.",
                    )
                resolved.append(sid)
            return resolved

        # Auto-select: use all enabled sources from DB that are also registered
        db_sources = (
            db.query(DiscoverySource)
            .filter(DiscoverySource.is_enabled == True)  # noqa: E712
            .all()
        )
        db_enabled = {s.source_id for s in db_sources}

        # Intersection of registered and DB-enabled
        # Fall back to all registered if DB is empty (first run)
        if db_enabled:
            candidates = [sid for sid in registered if sid in db_enabled]
        else:
            candidates = list(registered)

        # Production-safe default:
        # - exclude stubs from primary plan
        # - rank by data density (website-first sources before thin fallback)
        real_candidates = [sid for sid in candidates if "stub" not in sid]
        ranked = self._rank_sources_by_quality(real_candidates or candidates)
        # Website adapter requires explicit URL; skip in generic query mode.
        if not (job_create.source_specific or {}).get("website", {}).get("url"):
            ranked = [sid for sid in ranked if sid != "website"]
        return ranked

    @staticmethod
    def _rank_sources_by_quality(source_ids: list[str]) -> list[str]:
        """
        Deterministic source ranking for auto-selection.
        Higher score means richer expected company profile density.
        """
        quality_scores = {
            "clutch": 170,
            "yc_companies": 160,
            "product_hunt": 145,
            "search_api": 130,
            # API website-bearing source with stable JSON output
            "hn_algolia_api": 140,
            # Website-first richer discovery
            "bing_rss_web": 120,
            "website": 110,
            # Thin fallback source (kept for non-empty resilience only)
            "duckduckgo_web": 35,
        }
        return sorted(
            source_ids,
            key=lambda sid: (-quality_scores.get(sid, 60), sid),
        )

    @staticmethod
    def _compute_progress(job: DiscoveryJob) -> float:
        if job.total_sources == 0:
            return 0.0
        terminal = job.completed_sources + job.failed_sources
        return round(terminal / job.total_sources * 100, 1)

    @staticmethod
    def _get_max_retries(source_id: str) -> int:
        # Could be loaded from DB source config; hardcoded defaults for MVP
        defaults = {
            "clutch": 3,
            "yc_companies": 2,
            "product_hunt": 2,
            "search_api": 2,
            "hn_algolia_api": 3,
            "bing_rss_web": 4,
            "website": 3,
            "duckduckgo_web": 1,
            "directory_stub": 2,
            "dataset_stub": 0,
        }
        return defaults.get(source_id, 3)

    @staticmethod
    def _revoke_celery_task(task_id: str | None) -> None:
        if not task_id:
            return
        try:
            from app.workers.celery_app import celery_app
            celery_app.control.revoke(task_id, terminate=False)
        except Exception as e:
            logger.warning("Failed to revoke Celery task %s: %s", task_id, e)
