"""
Discovery Celery Tasks

Task topology:
  start_discovery_job          → discovery queue  (entry point per job)
  run_discovery_source         → fetch queue      (per-source execution)
  normalize_discovery_candidates → normalize queue  (company upsert)
  trigger_verification_task    → verification queue (stub, Phase 4)
  refresh_discovery_job_status → discovery queue  (progress recompute)
  watchdog_check_stuck_jobs    → discovery queue  (Celery beat, periodic)

Worker contract:
- All tasks are idempotent: check DB status before doing real work.
- run_discovery_source is acks_late=True to survive worker crash.
- Orchestrator owns state transitions; tasks call orchestrator methods.
- No source-specific logic here — all adapter calls go through AdapterFactory.
- All fetch I/O goes through FetchService (replaces old _execute_fetch stub).
  FetchService persists FetchRequests, FetchResults, and RawArtifacts to DB.
  Adapter parsing consumes RawResponse reconstructed from stored artifacts.

Queue routing rationale:
  discovery  — orchestration/coordination tasks (lightweight, fast)
  fetch      — source execution tasks (I/O-bound, may block, needs own workers)
  parse      — Phase 2: parsing separated from fetching (fetch.process_fetch_artifact)
  normalize  — company upsert tasks (DB-bound, concurrent-safe)
  verification — verification triggers (Phase 4)

Phase 2 async path (available now, not yet used by run_discovery_source):
  fetch.execute_fetch_request   → fetch_queue  (per-URL async execution)
  fetch.process_fetch_artifact  → parse_queue  (per-URL parse from stored artifact)
  fetch.finalize_crawl_run_if_ready → fetch_queue (join point)
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone

from celery import Task

from app.core.queues import Q_DISCOVERY, Q_FETCH, Q_NORMALIZE, Q_VERIFICATION
from app.core.task_bases import BaseDiscoveryTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


# ── Entry-point task ──────────────────────────────────────────────────────────


@celery_app.task(
    name="discovery.start_discovery_job",
    base=BaseDiscoveryTask,
    bind=True,
    acks_late=True,
    max_retries=3,
    default_retry_delay=15,
    queue=Q_DISCOVERY,
    time_limit=120,
    soft_time_limit=100,
)
def start_discovery_job(self: Task, job_id: str) -> dict:
    """
    Entry-point dispatched immediately after POST /search/discovery.
    Calls Orchestrator.start_job() to fan out per-source tasks.
    Retries on transient errors (DB connection loss, etc.).
    """
    from app.db.session import SessionLocal
    from app.discovery.services.orchestrator import DiscoveryOrchestrator

    db = SessionLocal()
    try:
        orchestrator = DiscoveryOrchestrator()
        dispatched = orchestrator.start_job(db, uuid.UUID(job_id))
        logger.info("start_discovery_job: job=%s dispatched=%d sources", job_id, dispatched)
        return {"status": "launched", "job_id": job_id, "dispatched": dispatched}

    except Exception as exc:
        logger.exception("start_discovery_job error: job=%s error=%s", job_id, exc)
        try:
            return self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            # Mark job as failed after all retries
            from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
            from sqlalchemy import update as sa_update
            db.execute(
                sa_update(DiscoveryJob)
                .where(DiscoveryJob.id == uuid.UUID(job_id))
                .values(
                    status=DiscoveryJobStatus.FAILED.value,
                    error_message=f"Failed to dispatch: {exc}",
                    completed_at=datetime.now(timezone.utc),
                )
            )
            db.commit()
            return {"status": "failed", "reason": str(exc)}

    finally:
        db.close()


# ── Source execution task ─────────────────────────────────────────────────────


@celery_app.task(
    name="discovery.run_discovery_source",
    bind=True,
    acks_late=True,
    max_retries=0,          # Orchestrator controls retries, not Celery auto-retry
    queue=Q_FETCH,
    time_limit=600,
    soft_time_limit=540,
)
def run_discovery_source(
    self: Task,
    job_source_id: str,
    use_proxy: bool = False,
) -> dict:
    """
    Execute one source adapter pipeline via the Fetch Layer:
      1.  Idempotency guard (skip if already terminal)
      2.  Build DiscoveryQuery + AdapterContext
      3.  mark_source_running()
      4.  Build FetchRequestSpec(s) via adapter.build_search_requests()
      5.  mark_source_fetching()
      6.  FetchService.create_crawl_run() → creates DB-backed execution record
      7.  FetchService.materialize_fetch_requests() → FetchRequest rows in DB
      8.  For each FetchRequest:
          a. FetchService.execute_and_persist() → HTTP + FetchResult + RawArtifact
          b. FetchService.reconstruct_raw_response() → RawResponse from stored artifact
          c. mark_source_parsing()
          d. adapter.parse_search_response(raw_response, query)
          e. Paginate if adapter signals has_more_pages
      9.  FetchService.finalize_crawl_run()
      10. mark_source_completed() or mark_source_failed()

    Phase 2: run_discovery_source fans out to execute_fetch_request tasks (async).
    Phase 2: process_fetch_artifact handles parse from stored artifacts per-URL.
    """
    from app.db.session import SessionLocal
    from app.discovery.adapters.factory import AdapterFactory
    from app.discovery.adapters.base import AdapterContext, AdapterError, AdapterErrorCode, DiscoveryQuery
    from app.discovery.models.job import DiscoveryJob
    from app.discovery.models.job_source import DiscoveryJobSource
    from app.discovery.services.orchestrator import DiscoveryOrchestrator
    from app.discovery.services.state_machine import SOURCE_TERMINAL_STATUSES

    db = SessionLocal()
    orchestrator = DiscoveryOrchestrator()

    try:
        js_id = uuid.UUID(job_source_id)

        # ── Idempotency guard ─────────────────────────────────────────────
        js = db.query(DiscoveryJobSource).filter(DiscoveryJobSource.id == js_id).first()
        if not js:
            logger.error("run_discovery_source: job_source=%s not found", job_source_id)
            return {"status": "error", "reason": "job_source_not_found"}

        if js.status in SOURCE_TERMINAL_STATUSES:
            logger.info(
                "run_discovery_source: job_source=%s already terminal (%s), skipping",
                job_source_id, js.status,
            )
            return {"status": "skipped", "reason": "already_terminal"}

        job = db.query(DiscoveryJob).filter(DiscoveryJob.id == js.job_id).first()
        if not job:
            logger.error("run_discovery_source: job=%s not found", js.job_id)
            return {"status": "error", "reason": "job_not_found"}

        # ── Build query + context ─────────────────────────────────────────
        params = job.search_params or {}
        query = DiscoveryQuery(
            query=params.get("query", ""),
            industry=params.get("industry"),
            country=params.get("country"),
            city=params.get("city"),
            company_size=params.get("company_size"),
            max_results=js.max_results,
            max_pages=js.max_pages,
            source_specific=(params.get("source_specific") or {}).get(js.source_id, {}),
        )
        context = AdapterContext(
            job_id=str(job.id),
            job_source_id=job_source_id,
            use_proxy=use_proxy,
            timeout_seconds=min(job.timeout_seconds, 120),
        )

        # ── Load adapter ──────────────────────────────────────────────────
        try:
            adapter = AdapterFactory.get(js.source_id)
        except KeyError as exc:
            logger.error(
                "adapter_not_found: job_source=%s source=%s error=%s",
                job_source_id, js.source_id, exc,
            )
            orchestrator.mark_source_failed(
                db, js_id,
                AdapterError(
                    source_id=js.source_id,
                    error_code=AdapterErrorCode.UNKNOWN,
                    message=f"Adapter '{js.source_id}' not registered",
                    is_retryable=False,
                ),
            )
            return {"status": "error", "reason": "adapter_not_found"}

        # ── Mark running ──────────────────────────────────────────────────
        orchestrator.mark_source_running(db, js_id, celery_task_id=self.request.id)

        # ── Build fetch specs ─────────────────────────────────────────────
        try:
            fetch_specs = adapter.build_search_requests(query, context)
        except Exception as exc:
            logger.error(
                "build_search_requests_error: job_source=%s source=%s error=%s",
                job_source_id, js.source_id, exc,
            )
            orchestrator.mark_source_failed(
                db, js_id,
                AdapterError(
                    source_id=js.source_id,
                    error_code=AdapterErrorCode.PARSE_ERROR,
                    message=f"build_search_requests raised: {exc}",
                    is_retryable=False,
                ),
            )
            return {"status": "error", "reason": "build_search_requests_error"}

        if not fetch_specs:
            logger.info(
                "no_fetch_specs: job_source=%s source=%s",
                job_source_id, js.source_id,
            )
            orchestrator.mark_source_failed(
                db, js_id,
                AdapterError(
                    source_id=js.source_id,
                    error_code=AdapterErrorCode.EMPTY_RESULT,
                    message="Adapter returned no FetchRequestSpecs",
                    is_retryable=False,
                ),
            )
            return {"status": "empty", "reason": "no_fetch_specs"}

        # ── Fetch + Parse loop (via Fetch Layer) ─────────────────────────
        from app.discovery.fetch.models import CrawlRunType
        from app.discovery.fetch.service import get_fetch_service

        fetch_service = get_fetch_service()
        orchestrator.mark_source_fetching(db, js_id)

        # Create a CrawlRun for this source execution
        crawl_run = fetch_service.create_crawl_run(
            db=db,
            source_id=js.source_id,
            run_type=CrawlRunType.SEARCH.value,
            discovery_job_id=job.id,
            discovery_job_source_id=js_id,
            metadata={
                "query": query.query,
                "industry": query.industry,
                "country": query.country,
                "max_results": query.max_results,
                "max_pages": query.max_pages,
            },
        )

        # Materialize all initial specs into fetch_requests
        fetch_requests = fetch_service.materialize_fetch_requests(
            db, crawl_run, fetch_specs
        )

        all_candidates = []
        fetch_start = datetime.now(timezone.utc)
        fetch_duration_ms = 0
        parse_duration_ms = 0

        for fetch_req in fetch_requests:
            # Execute HTTP (or stub) and persist FetchResult + RawArtifact
            fetch_result, artifact = fetch_service.execute_and_persist(db, fetch_req)
            fetch_duration_ms += fetch_result.latency_ms or 0

            # Reconstruct RawResponse from stored artifact for adapter parsing
            raw_response = fetch_service.reconstruct_raw_response(
                fetch_request=fetch_req,
                fetch_result=fetch_result,
                artifact=artifact,
            )

            if not fetch_result.success:
                adapter_error = adapter.classify_error(raw_response)
                logger.warning(
                    "fetch_error: job_source=%s source=%s error_type=%s retryable=%s",
                    job_source_id, js.source_id,
                    fetch_result.error_type, adapter_error.is_retryable,
                )
                orchestrator.mark_source_failed(db, js_id, adapter_error)
                fetch_service.finalize_crawl_run(db, crawl_run.id)
                return {
                    "status": "error",
                    "error_code": str(adapter_error.error_code),
                    "retryable": adapter_error.is_retryable,
                }

            # Parse via adapter (consumes stored artifact body, not in-memory blob)
            orchestrator.mark_source_parsing(db, js_id)
            parse_start = datetime.now(timezone.utc)

            try:
                parse_result = adapter.parse_search_response(raw_response, query)
            except Exception as exc:
                logger.error(
                    "parse_error: job_source=%s source=%s error=%s",
                    job_source_id, js.source_id, exc,
                )
                orchestrator.mark_source_failed(
                    db, js_id,
                    AdapterError(
                        source_id=js.source_id,
                        error_code=AdapterErrorCode.PARSE_ERROR,
                        message=str(exc),
                        is_retryable=False,
                    ),
                )
                fetch_service.finalize_crawl_run(db, crawl_run.id)
                return {"status": "error", "reason": "parse_error"}

            parse_duration_ms += int(
                (datetime.now(timezone.utc) - parse_start).total_seconds() * 1000
            )
            all_candidates.extend(parse_result.candidates)

            # ── Pagination ────────────────────────────────────────────────
            page_query = query
            page = 1
            while (
                parse_result.has_more_pages
                and len(all_candidates) < js.max_results
                and page < js.max_pages
            ):
                next_params = adapter.get_next_page_params(page_query, parse_result)
                if not next_params:
                    break

                next_specs = adapter.build_search_requests(next_params, context)
                if not next_specs:
                    break

                # Materialize next-page specs into the SAME crawl_run
                next_reqs = fetch_service.materialize_fetch_requests(
                    db, crawl_run, next_specs
                )
                if not next_reqs:
                    break

                next_result, next_artifact = fetch_service.execute_and_persist(
                    db, next_reqs[0]
                )
                fetch_duration_ms += next_result.latency_ms or 0

                if not next_result.success:
                    logger.warning(
                        "pagination_fetch_error: job_source=%s page=%d",
                        job_source_id, page + 1,
                    )
                    break

                next_raw = fetch_service.reconstruct_raw_response(
                    fetch_request=next_reqs[0],
                    fetch_result=next_result,
                    artifact=next_artifact,
                )
                parse_start = datetime.now(timezone.utc)
                try:
                    parse_result = adapter.parse_search_response(next_raw, next_params)
                except Exception:
                    break

                parse_duration_ms += int(
                    (datetime.now(timezone.utc) - parse_start).total_seconds() * 1000
                )
                all_candidates.extend(parse_result.candidates)
                page_query = next_params
                page += 1

        # Finalize the crawl_run (recomputes counters, sets terminal status)
        fetch_service.finalize_crawl_run(db, crawl_run.id)

        # ── Persist parsed candidates into parse layer ────────────────────
        from app.discovery.parse.service import ParsePersistenceService

        raw_artifact_id = str(artifact.id) if artifact else None
        parsed_companies = []
        try:
            parsed_companies = ParsePersistenceService.persist_candidates(
                db=db,
                candidates=all_candidates,
                source_id=js.source_id,
                discovery_job_id=str(job.id),
                discovery_job_source_id=job_source_id,
                raw_artifact_id=raw_artifact_id,
            )
        except Exception as exc:
            logger.warning(
                "parse_persist_error: job_source=%s source=%s error=%s — continuing",
                job_source_id, js.source_id, exc,
            )

        # ── Mark normalizing (then hand off to orchestrator) ──────────────
        orchestrator.mark_source_normalizing(db, js_id)

        orchestrator.mark_source_completed(
            db=db,
            job_source_id=js_id,
            candidates=all_candidates,
            fetch_duration_ms=fetch_duration_ms,
            parse_duration_ms=parse_duration_ms,
            parsed_companies=parsed_companies,
        )

        logger.info(
            "run_discovery_source done: job=%s source=%s candidates=%d parsed=%d pages=%d",
            job.id, js.source_id, len(all_candidates), len(parsed_companies),
            page if 'page' in dir() else 1,
        )
        return {
            "status": "success",
            "job_source_id": job_source_id,
            "candidate_count": len(all_candidates),
            "parsed_count": len(parsed_companies),
        }

    except Exception as exc:
        logger.exception(
            "run_discovery_source unhandled: job_source=%s error=%s",
            job_source_id, exc,
        )
        try:
            from app.discovery.adapters.base import AdapterError, AdapterErrorCode
            orchestrator.mark_source_failed(
                db,
                uuid.UUID(job_source_id),
                AdapterError(
                    source_id="unknown",
                    error_code=AdapterErrorCode.UNKNOWN,
                    message=str(exc),
                    is_retryable=True,
                ),
            )
        except Exception:
            pass
        return {"status": "error", "reason": str(exc)}

    finally:
        db.close()


# ── Normalization task ────────────────────────────────────────────────────────


@celery_app.task(
    name="discovery.normalize_discovery_candidates",
    bind=True,
    acks_late=True,
    max_retries=3,
    default_retry_delay=15,
    queue=Q_NORMALIZE,
    time_limit=300,
    soft_time_limit=270,
)
def normalize_discovery_candidates(
    self: Task,
    job_id: str,
    job_source_id: str,
    result_ids: list[str],
) -> dict:
    """
    Normalize discovery candidates into canonical Company records.

    Current behavior:
    - Upserts Company rows using domain-based dedup
    - Marks DiscoveryJobResult as NORMALIZED or SKIPPED
    - Updates normalized_count counters

    Phase 3: Replace with full canonical merge, data enrichment, dedup pipeline.
    """
    from app.db.session import SessionLocal
    from app.discovery.models.job import DiscoveryJob
    from app.discovery.models.job_result import DiscoveryJobResult, NormalizationStatus
    from app.discovery.models.job_source import DiscoveryJobSource
    from sqlalchemy import update as sa_update

    db = SessionLocal()
    try:
        result_uuids = [uuid.UUID(rid) for rid in result_ids]

        rows = (
            db.query(DiscoveryJobResult)
            .filter(
                DiscoveryJobResult.id.in_(result_uuids),
                DiscoveryJobResult.normalization_status
                == NormalizationStatus.PENDING.value,
            )
            .all()
        )

        if not rows:
            logger.debug(
                "normalize_discovery_candidates: no pending rows for job=%s source=%s",
                job_id, job_source_id,
            )
            return {"status": "skipped", "reason": "no_pending_results"}

        normalized_count = 0
        for row in rows:
            candidate_data = row.candidate_data or {}
            try:
                company_id = _upsert_company(db, candidate_data)
            except Exception as exc:
                logger.warning(
                    "company_upsert_failed: result=%s error=%s", row.id, exc
                )
                row.normalization_status = NormalizationStatus.FAILED.value
                continue

            if company_id:
                row.company_id = company_id
                row.normalization_status = NormalizationStatus.NORMALIZED.value
            else:
                row.normalization_status = NormalizationStatus.SKIPPED.value
            normalized_count += 1

        # Update normalized_count counters
        db.execute(
            sa_update(DiscoveryJobSource)
            .where(DiscoveryJobSource.id == uuid.UUID(job_source_id))
            .values(
                normalized_result_count=DiscoveryJobSource.normalized_result_count
                + normalized_count
            )
        )
        db.execute(
            sa_update(DiscoveryJob)
            .where(DiscoveryJob.id == uuid.UUID(job_id))
            .values(
                normalized_count=DiscoveryJob.normalized_count + normalized_count
            )
        )
        db.commit()

        logger.info(
            "normalize_discovery_candidates done: job=%s source=%s normalized=%d total=%d",
            job_id, job_source_id, normalized_count, len(rows),
        )
        return {"status": "success", "normalized_count": normalized_count}

    except Exception as exc:
        db.rollback()
        logger.exception(
            "normalize_discovery_candidates error: job=%s source=%s error=%s",
            job_id, job_source_id, exc,
        )
        try:
            return self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "failed", "reason": str(exc)}

    finally:
        db.close()


# ── Progress refresh task ─────────────────────────────────────────────────────


@celery_app.task(
    name="discovery.refresh_discovery_job_status",
    bind=True,
    max_retries=2,
    default_retry_delay=5,
    queue=Q_DISCOVERY,
    time_limit=60,
)
def refresh_discovery_job_status(self: Task, job_id: str) -> dict:
    """
    Recompute job progress counters from DB state and finalize if ready.
    Called after each source completes and periodically by the watchdog.
    Safe to run concurrently — all updates are idempotent.
    """
    from app.db.session import SessionLocal
    from app.discovery.services.orchestrator import DiscoveryOrchestrator
    from app.discovery.services.state_machine import JOB_TERMINAL_STATUSES

    db = SessionLocal()
    try:
        orchestrator = DiscoveryOrchestrator()
        job = orchestrator.refresh_job_progress(db, uuid.UUID(job_id))

        # Don't try to finalize an already-terminal job
        if job.status in JOB_TERMINAL_STATUSES:
            return {"status": "already_terminal", "job_status": job.status}

        finalized = orchestrator.finalize_job_if_ready(db, uuid.UUID(job_id))

        logger.debug(
            "refresh_discovery_job_status: job=%s finalized=%s "
            "completed=%d failed=%d active=%d",
            job_id, finalized,
            job.completed_sources, job.failed_sources, job.active_sources,
        )
        return {
            "status": "refreshed",
            "finalized": finalized,
            "job_status": job.status,
            "completed_sources": job.completed_sources,
            "failed_sources": job.failed_sources,
            "active_sources": job.active_sources,
            "result_count": job.result_count,
        }

    except Exception as exc:
        logger.exception(
            "refresh_discovery_job_status error: job=%s error=%s", job_id, exc
        )
        try:
            return self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "error", "reason": str(exc)}
    finally:
        db.close()


# ── Verification trigger task ─────────────────────────────────────────────────


@celery_app.task(
    name="discovery.trigger_verification",
    queue=Q_VERIFICATION,
    time_limit=60,
    max_retries=1,
)
def trigger_verification_task(job_id: str) -> dict:
    """
    Stub: trigger verification pipeline for all normalized companies in this job.
    Phase 4: implement email/phone/domain verification.

    Current behavior: collects company_ids, logs them, no actual verification.
    """
    from app.db.session import SessionLocal
    from app.discovery.models.job_result import DiscoveryJobResult, NormalizationStatus

    db = SessionLocal()
    try:
        company_rows = (
            db.query(DiscoveryJobResult.company_id)
            .filter(
                DiscoveryJobResult.job_id == uuid.UUID(job_id),
                DiscoveryJobResult.normalization_status
                == NormalizationStatus.NORMALIZED.value,
                DiscoveryJobResult.company_id.isnot(None),
            )
            .distinct()
            .all()
        )
        company_ids = [row[0] for row in company_rows]

        logger.info(
            "trigger_verification (stub): job=%s companies=%d",
            job_id, len(company_ids),
        )
        # TODO Phase 4: dispatch verify_company.apply_async per company_id
        return {"status": "triggered", "company_count": len(company_ids)}

    finally:
        db.close()


# ── Watchdog task ─────────────────────────────────────────────────────────────


@celery_app.task(
    name="discovery.watchdog_check_stuck_jobs",
    queue=Q_DISCOVERY,
    time_limit=120,
    ignore_result=True,
)
def watchdog_check_stuck_jobs() -> dict:
    """
    Periodic task (Celery beat, every 5 minutes).
    Detects jobs stuck in RUNNING without recent updates.
    Phase 2: add auto-recovery via orchestrator.recover_stuck_job().
    """
    from app.db.session import SessionLocal
    from app.discovery.services.orchestrator import DiscoveryOrchestrator

    db = SessionLocal()
    try:
        orchestrator = DiscoveryOrchestrator()
        stuck_ids = orchestrator.detect_stuck_jobs(db, stuck_threshold_minutes=30)

        if stuck_ids:
            logger.warning(
                "watchdog: %d stuck jobs: %s",
                len(stuck_ids),
                [str(j) for j in stuck_ids],
            )
            # TODO Phase 2: auto-recover with orchestrator.recover_stuck_job()

        return {
            "status": "ok",
            "stuck_count": len(stuck_ids),
            "stuck_ids": [str(j) for j in stuck_ids],
        }
    finally:
        db.close()


# ── Back-compat task names ────────────────────────────────────────────────────

# Keep old task names registered so any in-flight tasks don't break
launch_job_task = start_discovery_job
run_source_task = run_discovery_source
normalize_candidates_task = normalize_discovery_candidates


# ── Deprecated fetch stub (kept for backward compat with direct callers) ──────


def _execute_fetch(spec) -> "RawResponse":
    """
    Deprecated: use FetchService.execute_and_persist() instead.

    This stub is retained so any code that references _execute_fetch directly
    still works without crashing. It returns an empty-body success response.
    run_discovery_source no longer calls this function.
    """
    from app.discovery.adapters.base import RawResponse

    return RawResponse(
        status_code=200,
        headers={"content-type": "application/octet-stream"},
        body=b"",
        fetched_at=datetime.now(timezone.utc),
        source_url=spec.url,
        fetch_duration_ms=0,
        metadata=spec.metadata,
    )


def _upsert_company(db, candidate_data: dict) -> int | None:
    """
    Upsert a company from DiscoveredCandidate dict.
    Uses domain as dedup key; handles concurrent inserts via IntegrityError catch.
    Returns company.id or None if nothing to insert.
    """
    from sqlalchemy.exc import IntegrityError

    from app.models.company import Company
    from app.services.search_service import _normalize_domain

    name = candidate_data.get("company_name")
    website = candidate_data.get("website")
    domain_raw = candidate_data.get("domain") or website
    domain = _normalize_domain(domain_raw) if domain_raw else None

    if not name and not domain:
        return None

    # Check for existing company by domain (primary dedup key)
    if domain:
        existing = db.query(Company).filter(Company.domain == domain).first()
        if existing:
            return existing.id

    company = Company(
        name=name,
        domain=domain,
        website=website,
        description=candidate_data.get("description"),
        industry=candidate_data.get("industry"),
        country=candidate_data.get("country"),
        city=candidate_data.get("city"),
        company_size=candidate_data.get("employee_count_range"),
        linkedin_url=candidate_data.get("linkedin_url"),
        status="discovered",
    )
    db.add(company)

    try:
        db.flush()
        return company.id
    except IntegrityError:
        db.rollback()
        # Concurrent insert: find the winner
        if domain:
            existing = db.query(Company).filter(Company.domain == domain).first()
            return existing.id if existing else None
        return None
