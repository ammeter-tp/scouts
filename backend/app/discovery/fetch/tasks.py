"""
Fetch Layer — Celery Tasks

Task topology for Phase 2 async fetch execution.

Phase 1 note:
  run_discovery_source() uses FetchService.execute_and_persist() synchronously.
  These tasks provide the ASYNC PATH that Phase 2 will migrate to.

Phase 2 migration path:
  run_discovery_source
    → create_crawl_run()
    → materialize_fetch_requests()
    → dispatch execute_fetch_request tasks (fan-out)
    [returns — does not wait]

  execute_fetch_request
    → http fetch → persist FetchResult + RawArtifact
    → dispatch process_fetch_artifact (parse queue)
    → dispatch finalize_crawl_run_if_ready (check completion)

  process_fetch_artifact
    → load artifact from storage
    → adapter.parse_search_response()
    → orchestrator.accumulate_page_candidates()
    → dispatch finalize_crawl_run_if_ready

  finalize_crawl_run_if_ready
    → check all FetchRequests terminal
    → if done: fetch_service.finalize_crawl_run()
    → orchestrator.finalize_source_from_crawl() → mark source SUCCESS/PARTIAL

Queue routing:
  execute_fetch_request      → fetch_queue    (I/O-heavy)
  process_fetch_artifact     → parse_queue    (CPU-light, will be heavier in Phase 3)
  finalize_crawl_run_if_ready → fetch_queue   (DB coordination)
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from celery import Task

from app.core.queues import Q_BROWSER_FETCH, Q_FETCH, Q_PARSE
from app.core.task_bases import BaseFetchTask, BaseParseTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


# ── execute_fetch_request ─────────────────────────────────────────────────────


@celery_app.task(
    name="fetch.execute_fetch_request",
    base=BaseFetchTask,
    bind=True,
    acks_late=True,
    max_retries=4,
    default_retry_delay=30,
    queue=Q_FETCH,
    time_limit=120,
    soft_time_limit=100,
)
def execute_fetch_request(self: Task, fetch_request_id: str) -> dict[str, Any]:
    """
    Execute and persist one FetchRequest.

    Anti-ban routing:
    - If requires_browser=True, dispatches execute_browser_fetch_request instead.
    - If rate-limited/in-cooldown, reschedules with policy-driven delay.

    Retry behaviour:
    - Retries on transient errors (network, timeout, 5xx) up to max_retries.
    - Non-retryable errors (4xx, parse error, adapter not found) are terminal.
    - retry_count is incremented by FetchService.execute_and_persist().

    After successful fetch:
    - Dispatches process_fetch_artifact to parse_queue.
    - Dispatches finalize_crawl_run_if_ready after artifact is stored.

    After failed fetch (max retries exhausted):
    - Marks FetchRequest DROPPED.
    - Still dispatches finalize_crawl_run_if_ready so the run can finalize.
    """
    from app.db.session import SessionLocal
    from app.discovery.fetch.models import (
        FetchRequest,
        FetchRequestStatus,
        CrawlRun,
    )
    from app.discovery.fetch.service import get_fetch_service

    db = SessionLocal()
    fetch_service = get_fetch_service()

    try:
        req_id = uuid.UUID(fetch_request_id)
        fetch_req = db.query(FetchRequest).filter(FetchRequest.id == req_id).first()

        if not fetch_req:
            logger.error("execute_fetch_request: request=%s not found", fetch_request_id)
            return {"status": "error", "reason": "not_found"}

        # Idempotency: skip if already in a terminal state
        if fetch_req.status in (
            FetchRequestStatus.SUCCESS.value,
            FetchRequestStatus.DROPPED.value,
        ):
            logger.info(
                "execute_fetch_request: req=%s already terminal (%s), skipping",
                fetch_request_id, fetch_req.status,
            )
            return {"status": "skipped", "reason": "already_terminal"}

        logger.info(
            "fetch_task_started: req=%s url=%s attempt=%d requires_browser=%s",
            fetch_request_id, fetch_req.url,
            fetch_req.retry_count + 1, fetch_req.requires_browser,
        )

        # ── Browser routing (Phase 2 prep) ────────────────────────────────
        if fetch_req.requires_browser:
            logger.info(
                "browser_routing: req=%s url=%s → browser_fetch_queue",
                fetch_request_id, fetch_req.url,
            )
            from app.discovery.fetch.browser_tasks import execute_browser_fetch_request
            execute_browser_fetch_request.apply_async(
                kwargs={"fetch_request_id": fetch_request_id},
                queue=Q_BROWSER_FETCH,
            )
            return {"status": "routed", "queue": Q_BROWSER_FETCH}

        # ── Execute and persist (with anti-ban integration) ───────────────
        fetch_result, artifact = fetch_service.execute_and_persist(db, fetch_req)

        # Refresh fetch_req to see updated status after execute_and_persist
        db.refresh(fetch_req)

        if fetch_result.success:
            # Dispatch parse task
            process_fetch_artifact.apply_async(
                kwargs={"fetch_request_id": fetch_request_id},
                queue=Q_PARSE,
            )
            logger.info(
                "fetch_task_completed: req=%s dispatched_parse=True",
                fetch_request_id,
            )
        elif fetch_req.status == FetchRequestStatus.RETRY.value:
            # Re-enqueue self for retry with policy-driven backoff
            from app.discovery.fetch.policies import PolicyResolver
            policy = PolicyResolver.get_policy(fetch_req.source_id)
            retry_delay = PolicyResolver.compute_backoff_seconds(
                policy,
                attempt=fetch_req.retry_count,
                error_type=fetch_result.error_type,
            )
            logger.warning(
                "fetch_task_retry: req=%s error_type=%s attempt=%d delay=%ds",
                fetch_request_id, fetch_result.error_type,
                fetch_req.retry_count, retry_delay,
            )
            raise self.retry(
                kwargs={"fetch_request_id": fetch_request_id},
                countdown=retry_delay,
                exc=RuntimeError(
                    f"Fetch failed with {fetch_result.error_type}, scheduling retry"
                ),
            )
        else:
            logger.error(
                "fetch_task_failed: req=%s error_type=%s — marking terminal",
                fetch_request_id, fetch_result.error_type,
            )

        # Always trigger crawl run progress check
        finalize_crawl_run_if_ready.apply_async(
            kwargs={"crawl_run_id": str(fetch_req.crawl_run_id)},
            queue=Q_FETCH,
            countdown=2,  # short delay so parse task can run first
        )

        return {
            "status": "success" if fetch_result.success else "failed",
            "fetch_result_id": str(fetch_result.id),
            "artifact_id": str(artifact.id) if artifact else None,
        }

    except self.MaxRetriesExceededError:
        # Mark as DROPPED
        from sqlalchemy import update
        from app.discovery.fetch.models import FetchRequest as FR
        db.execute(
            update(FR).where(FR.id == uuid.UUID(fetch_request_id))
            .values(status=FetchRequestStatus.DROPPED.value, finished_at=datetime.now(timezone.utc))
        )
        db.commit()
        logger.error("fetch_task_dropped: req=%s max retries exhausted", fetch_request_id)
        return {"status": "dropped", "reason": "max_retries_exceeded"}

    finally:
        db.close()


# ── process_fetch_artifact ────────────────────────────────────────────────────


@celery_app.task(
    name="fetch.process_fetch_artifact",
    base=BaseParseTask,
    bind=True,
    acks_late=True,
    max_retries=1,            # parse errors rarely benefit from retry
    default_retry_delay=10,
    queue=Q_PARSE,
    time_limit=180,
    soft_time_limit=150,
)
def process_fetch_artifact(self: Task, fetch_request_id: str) -> dict[str, Any]:
    """
    Parse a stored RawArtifact through the appropriate source adapter.

    Flow (Phase 2 async path):
    1. Load FetchRequest → CrawlRun → DiscoveryJobSource → DiscoveryJob
    2. Reconstruct DiscoveryQuery and AdapterContext from DB
    3. Reconstruct RawResponse from stored artifact via FetchService
    4. Call adapter.parse_search_response(raw_response, query)
    5. Accumulate candidates via orchestrator.accumulate_page_candidates()
    6. If adapter reports has_more_pages: materialize next-page requests + dispatch
    7. Dispatch finalize_crawl_run_if_ready

    Parse errors:
    - ValueError from adapter.parse_search_response → log, mark FAILED, no retry
    - Unexpected exceptions → retry once

    Source-specific logic stays in the adapter.
    This task is source-agnostic: it only coordinates the handoff.
    """
    from app.db.session import SessionLocal
    from app.discovery.adapters.base import (
        AdapterContext,
        AdapterError,
        AdapterErrorCode,
        DiscoveryQuery,
    )
    from app.discovery.adapters.factory import AdapterFactory
    from app.discovery.fetch.models import (
        FetchRequest,
        FetchRequestStatus,
        FetchResult,
        RawArtifact,
        FetchRequestType,
    )
    from app.discovery.fetch.service import get_fetch_service
    from app.discovery.models.job import DiscoveryJob
    from app.discovery.models.job_source import DiscoveryJobSource
    from app.discovery.services.orchestrator import DiscoveryOrchestrator

    db = SessionLocal()
    fetch_service = get_fetch_service()
    orchestrator = DiscoveryOrchestrator()

    try:
        req_id = uuid.UUID(fetch_request_id)
        fetch_req = db.query(FetchRequest).filter(FetchRequest.id == req_id).first()
        if not fetch_req:
            return {"status": "error", "reason": "request_not_found"}

        # Load ancestry chain
        crawl_run = fetch_req.crawl_run
        if not crawl_run or not crawl_run.discovery_job_source_id:
            # Crawl run without a discovery context — skip orchestrator integration
            logger.warning(
                "process_fetch_artifact: req=%s has no discovery_job_source, skipping",
                fetch_request_id,
            )
            return {"status": "skipped", "reason": "no_discovery_context"}

        js = (
            db.query(DiscoveryJobSource)
            .filter(DiscoveryJobSource.id == crawl_run.discovery_job_source_id)
            .first()
        )
        if not js:
            return {"status": "error", "reason": "job_source_not_found"}

        job = db.query(DiscoveryJob).filter(DiscoveryJob.id == js.job_id).first()
        if not job:
            return {"status": "error", "reason": "job_not_found"}

        # Reconstruct query + context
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
            job_source_id=str(js.id),
        )

        # Load adapter
        try:
            adapter = AdapterFactory.get(js.source_id)
        except KeyError:
            logger.error(
                "process_fetch_artifact: adapter '%s' not registered", js.source_id
            )
            return {"status": "error", "reason": "adapter_not_found"}

        # Load latest fetch result for this request
        fetch_result = (
            db.query(FetchResult)
            .filter(FetchResult.fetch_request_id == req_id)
            .order_by(FetchResult.fetched_at.desc())
            .first()
        )
        if not fetch_result:
            return {"status": "error", "reason": "fetch_result_not_found"}

        # Load artifact (may be None for empty/stub responses)
        artifact = (
            db.query(RawArtifact)
            .filter(RawArtifact.fetch_result_id == fetch_result.id)
            .first()
        )

        # Reconstruct RawResponse from stored artifact
        raw_response = fetch_service.reconstruct_raw_response(
            fetch_request=fetch_req,
            fetch_result=fetch_result,
            artifact=artifact,
        )

        # Parse through adapter
        try:
            orchestrator.mark_source_parsing(db, js.id)
            parse_result = adapter.parse_search_response(raw_response, query)
        except ValueError as exc:
            logger.error(
                "process_fetch_artifact: parse_error req=%s source=%s error=%s",
                fetch_request_id, js.source_id, exc,
            )
            # Parse errors are non-retryable: mark failed and continue
            return {"status": "parse_error", "reason": str(exc)}

        candidates = parse_result.candidates
        logger.info(
            "process_fetch_artifact: parsed req=%s source=%s candidates=%d has_more=%s",
            fetch_request_id, js.source_id,
            len(candidates), parse_result.has_more_pages,
        )

        # Phase 2: If adapter signals more pages, dispatch next-page fetch tasks
        if (
            parse_result.has_more_pages
            and fetch_req.request_type == FetchRequestType.SEARCH.value
        ):
            next_query = adapter.get_next_page_params(query, parse_result)
            if next_query:
                next_specs = adapter.build_search_requests(next_query, context)
                if next_specs:
                    new_reqs = fetch_service.materialize_fetch_requests(
                        db, crawl_run, next_specs
                    )
                    for new_req in new_reqs:
                        execute_fetch_request.apply_async(
                            kwargs={"fetch_request_id": str(new_req.id)},
                            queue=Q_FETCH,
                        )
                    logger.info(
                        "process_fetch_artifact: dispatched %d next-page requests for crawl_run=%s",
                        len(new_reqs), crawl_run.id,
                    )

        # Accumulate candidates into orchestrator
        # Phase 2 note: calls mark_source_completed IF this is the only/final request.
        # Full multi-page fan-in uses finalize_crawl_run_if_ready as the join point.
        # For now, hand off candidates immediately.
        if candidates:
            orchestrator.mark_source_normalizing(db, js.id)
            orchestrator.mark_source_completed(
                db=db,
                job_source_id=js.id,
                candidates=candidates,
                fetch_duration_ms=fetch_result.latency_ms or 0,
                parse_duration_ms=0,
            )

        # Trigger crawl run finalization check
        finalize_crawl_run_if_ready.apply_async(
            kwargs={"crawl_run_id": str(crawl_run.id)},
            queue=Q_FETCH,
            countdown=1,
        )

        return {
            "status": "success",
            "candidate_count": len(candidates),
            "crawl_run_id": str(crawl_run.id),
        }

    except Exception as exc:
        logger.exception(
            "process_fetch_artifact unhandled: req=%s error=%s", fetch_request_id, exc
        )
        try:
            raise self.retry(exc=exc, countdown=10)
        except self.MaxRetriesExceededError:
            return {"status": "error", "reason": str(exc)}
    finally:
        db.close()


# ── finalize_crawl_run_if_ready ───────────────────────────────────────────────


@celery_app.task(
    name="fetch.finalize_crawl_run_if_ready",
    base=BaseFetchTask,
    bind=True,
    acks_late=True,
    max_retries=2,
    default_retry_delay=5,
    queue=Q_FETCH,
    time_limit=60,
    soft_time_limit=50,
)
def finalize_crawl_run_if_ready(self: Task, crawl_run_id: str) -> dict[str, Any]:
    """
    Recompute CrawlRun progress and finalize if all FetchRequests are terminal.

    A FetchRequest is terminal when its status is in:
      SUCCESS | FAILED | DROPPED

    If all requests are terminal: finalize the CrawlRun (COMPLETED / PARTIAL / FAILED).
    If not all terminal: update counters only (non-final state).

    Idempotent: safe to call multiple times.
    """
    from app.db.session import SessionLocal
    from app.discovery.fetch.models import (
        CrawlRun,
        CrawlRunStatus,
        FetchRequest,
        FetchRequestStatus,
    )
    from app.discovery.fetch.service import get_fetch_service
    from sqlalchemy import func

    db = SessionLocal()
    fetch_service = get_fetch_service()

    try:
        run_id = uuid.UUID(crawl_run_id)

        run = db.query(CrawlRun).filter(CrawlRun.id == run_id).first()
        if not run:
            return {"status": "error", "reason": "crawl_run_not_found"}

        # Already finalized
        if run.status in (
            CrawlRunStatus.COMPLETED.value,
            CrawlRunStatus.FAILED.value,
            CrawlRunStatus.PARTIAL.value,
        ):
            return {"status": "already_finalized", "final_status": run.status}

        # Count total vs terminal requests
        total = (
            db.query(func.count(FetchRequest.id))
            .filter(FetchRequest.crawl_run_id == run_id)
            .scalar()
        ) or 0

        terminal_statuses = [
            FetchRequestStatus.SUCCESS.value,
            FetchRequestStatus.FAILED.value,
            FetchRequestStatus.DROPPED.value,
        ]
        terminal_count = (
            db.query(func.count(FetchRequest.id))
            .filter(
                FetchRequest.crawl_run_id == run_id,
                FetchRequest.status.in_(terminal_statuses),
            )
            .scalar()
        ) or 0

        if terminal_count < total:
            # Not all requests done — update counters and return
            fetch_service.update_crawl_run_progress(db, run_id)
            logger.debug(
                "finalize_crawl_run: run=%s not ready (%d/%d terminal)",
                crawl_run_id, terminal_count, total,
            )
            return {"status": "pending", "terminal": terminal_count, "total": total}

        # All done — finalize
        logger.info(
            "finalize_crawl_run: run=%s all %d requests terminal, finalizing",
            crawl_run_id, total,
        )
        finalized = fetch_service.finalize_crawl_run(db, run_id)
        return {
            "status": "finalized",
            "final_status": finalized.status,
            "completed": finalized.completed_requests,
            "failed": finalized.failed_requests,
            "total": finalized.total_requests,
        }

    except Exception as exc:
        logger.exception(
            "finalize_crawl_run_if_ready unhandled: run=%s error=%s", crawl_run_id, exc
        )
        try:
            raise self.retry(exc=exc, countdown=5)
        except self.MaxRetriesExceededError:
            return {"status": "error", "reason": str(exc)}
    finally:
        db.close()
