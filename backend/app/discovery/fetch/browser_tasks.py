"""
Browser Fetch Tasks — Phase 2 preparation infrastructure.

This module establishes the routing and task skeleton for browser-rendered
fetching. Full Playwright/browser automation is not yet implemented.

Architecture:
- requires_browser=True on FetchRequest → route to browser_fetch_queue
- execute_browser_fetch_request handles the task
- Phase 2: replace the NotImplemented stub with real Playwright execution

Queue routing:
  browser_fetch  — isolated worker pool for browser processes
                   (higher memory, separate scaling group)

Phase 2 TODOs:
  - Integrate playwright-python or pyppeteer
  - Implement browser session pool (reuse tabs to reduce startup cost)
  - Per-domain browser profile management (cookies, localStorage)
  - Anti-detection: stealth plugin, randomised viewport, realistic mouse paths
  - Screenshot-on-failure for debugging
  - CAPTCHA detection and circuit-breaker
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from celery import Task

from app.core.queues import Q_BROWSER_FETCH
from app.core.task_bases import BaseBrowserFetchTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)

# Sentinel: set to True when browser automation is available.
# Phase 2: flip this when Playwright is wired.
_BROWSER_AVAILABLE: bool = False


# ── execute_browser_fetch_request ─────────────────────────────────────────────


@celery_app.task(
    name="fetch.execute_browser_fetch_request",
    base=BaseBrowserFetchTask,
    bind=True,
    acks_late=True,
    max_retries=2,
    default_retry_delay=60,
    queue=Q_BROWSER_FETCH,
    time_limit=300,
    soft_time_limit=270,
)
def execute_browser_fetch_request(
    self: Task,
    fetch_request_id: str,
    session_id: str | None = None,
) -> dict[str, Any]:
    """
    Execute a browser-rendered fetch for fetch_request_id.

    Phase 1 (current): Marks the request as FAILED with error_type=NOT_IMPLEMENTED.
    Phase 2: Replace _browser_execute() stub with real Playwright execution.

    Args:
        fetch_request_id: UUID of the FetchRequest to execute.
        session_id: Optional browser session ID for session reuse (Phase 2).
    """
    from app.db.session import SessionLocal
    from app.discovery.fetch.models import FetchRequest, FetchRequestStatus

    db = SessionLocal()
    try:
        req_id = uuid.UUID(fetch_request_id)
        fetch_req = db.query(FetchRequest).filter(FetchRequest.id == req_id).first()

        if not fetch_req:
            logger.error(
                "execute_browser_fetch_request: req=%s not found", fetch_request_id
            )
            return {"status": "error", "reason": "not_found"}

        # Idempotency guard
        if fetch_req.status in (
            FetchRequestStatus.SUCCESS.value,
            FetchRequestStatus.DROPPED.value,
        ):
            return {"status": "skipped", "reason": "already_terminal"}

        logger.info(
            "browser_fetch_task_started: req=%s url=%s session=%s requires_browser=%s",
            fetch_request_id, fetch_req.url, session_id, fetch_req.requires_browser,
        )

        if _BROWSER_AVAILABLE:
            # Phase 2 path: real browser execution
            return _browser_execute(fetch_req, session_id, db)
        else:
            # Phase 1: stub — mark as failed with explicit "not implemented" reason
            return _browser_not_implemented(fetch_req, db)

    except Exception as exc:
        logger.exception(
            "execute_browser_fetch_request unhandled: req=%s error=%s",
            fetch_request_id, exc,
        )
        try:
            raise self.retry(exc=exc, countdown=30)
        except self.MaxRetriesExceededError:
            return {"status": "error", "reason": str(exc)}
    finally:
        db.close()


# ── Phase 1 stub ──────────────────────────────────────────────────────────────


def _browser_not_implemented(
    fetch_req: Any,
    db: Any,
) -> dict[str, Any]:
    """
    Phase 1: Record a NOT_IMPLEMENTED failure for browser-required requests.

    This is intentionally explicit, not silently failing.
    Source health will record this as a failure and the source task will
    receive a retryable error — allowing retry scheduling for Phase 2.
    """
    from sqlalchemy import update
    from app.discovery.fetch.models import FetchRequest, FetchResult, FetchRequestStatus
    from app.discovery.fetch.health import SourceHealthService

    now = datetime.now(timezone.utc)

    # Persist a FetchResult indicating the failure reason
    result = FetchResult(
        fetch_request_id=fetch_req.id,
        status_code=None,
        success=False,
        latency_ms=0,
        blocked=False,
        error_type="not_implemented",
        error_message=(
            "Browser fetch not implemented in Phase 1. "
            "Upgrade to Phase 2 worker to execute browser-rendered requests."
        ),
        attempt=fetch_req.retry_count + 1,
        fetched_at=now,
    )
    db.add(result)

    # Mark FetchRequest as DROPPED (cannot proceed without browser support)
    db.execute(
        update(FetchRequest)
        .where(FetchRequest.id == fetch_req.id)
        .values(
            status=FetchRequestStatus.DROPPED.value,
            finished_at=now,
            retry_count=fetch_req.retry_count + 1,
        )
    )
    db.commit()

    # Record in health stats as a failure
    try:
        SourceHealthService.record_failure(
            db, fetch_req.source_id, fetch_req.domain, "not_implemented"
        )
    except Exception:
        pass

    logger.warning(
        "browser_fetch_not_implemented: req=%s source=%s url=%s — "
        "Phase 2 browser worker required",
        fetch_req.id, fetch_req.source_id, fetch_req.url,
    )
    return {
        "status": "not_implemented",
        "reason": "browser_fetch_requires_phase2",
        "fetch_request_id": str(fetch_req.id),
    }


# ── Phase 2 stub ──────────────────────────────────────────────────────────────


def _browser_execute(
    fetch_req: Any,
    session_id: str | None,
    db: Any,
) -> dict[str, Any]:
    """
    Phase 2 browser execution hook.

    TODO Phase 2:
    - Import and initialise Playwright sync/async API
    - Retrieve or create browser session from pool
    - Navigate to fetch_req.url
    - Wait for network idle / custom selector
    - Extract page source (response body)
    - Detect CAPTCHA challenges → circuit-break + cooldown
    - Persist FetchResult + RawArtifact (via FetchService)
    - Dispatch process_fetch_artifact if successful
    """
    raise NotImplementedError(
        "Phase 2 browser execution not yet implemented. "
        "Set _BROWSER_AVAILABLE = True and implement _browser_execute "
        "with a real Playwright integration."
    )
