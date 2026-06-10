"""
FetchService

Central coordinator for the fetch layer.

Responsibilities:
- create / manage CrawlRun lifecycle
- materialize FetchRequestSpec → FetchRequest DB rows
- execute HTTP requests (via _http_fetch or stub routing)
- persist FetchResult and RawArtifact metadata
- reconstruct RawResponse from stored artifacts for adapter parsing
- recompute CrawlRun progress counters

Anti-ban integration (Phase 1):
- pre-execution: cooldown check, rate limit check, header profile selection
- post-execution: source health update, cooldown application on block/429

Architecture rules enforced here:
- FetchService does NOT parse HTML/JSON — adapters do that
- FetchService does NOT interact with DiscoveryOrchestrator directly
  (the task layer bridges fetch ↔ orchestrator)
- FetchService is stateless — all state passed via DB session
- Storage, rate-limiter, and cooldown backends are injected for testability
"""
from __future__ import annotations

import hashlib
import logging
import random
import time
import uuid
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

import httpx
from sqlalchemy import func, update
from sqlalchemy.orm import Session

from app.discovery.adapters.base import FetchRequestSpec, RawResponse
from app.discovery.fetch.classifier import ClassifiedResponse, FetchErrorType, ResponseClassifier
from app.discovery.fetch.models import (
    CrawlRun,
    CrawlRunStatus,
    CrawlRunType,
    FetchRequest,
    FetchRequestStatus,
    FetchRequestType,
    FetchResult,
    RawArtifact,
    RawArtifactType,
    StorageBackend,
)
from app.discovery.fetch.storage import ArtifactRef, RawArtifactStorage, get_storage

if TYPE_CHECKING:
    from app.discovery.fetch.cooldown import CooldownManager
    from app.discovery.fetch.policies import AntiBanPolicy
    from app.discovery.fetch.rate_limit import DomainRateLimiter

logger = logging.getLogger(__name__)

# ── URL scheme / source routing ───────────────────────────────────────────────

_STUB_URL_PREFIXES = (
    "dataset://",
    "https://stub-",
    "http://stub-",
)


def _is_stub_request(fetch_request: FetchRequest) -> bool:
    """True if this request should use a synthetic (no-I/O) response."""
    url = fetch_request.url
    if any(url.startswith(p) for p in _STUB_URL_PREFIXES):
        return True
    # Source-slug-based routing: stubs have "stub" in their source_id
    return "stub" in fetch_request.source_id


def _dedupe_key(url: str, source_id: str) -> str:
    """Stable content-address for dedup checks."""
    return hashlib.sha256(f"{source_id}::{url}".encode()).hexdigest()[:32]


def _domain_from_url(url: str) -> str | None:
    """Extract hostname from URL without importing urllib at module level."""
    try:
        from urllib.parse import urlparse
        host = urlparse(url).hostname
        return host[:255] if host else None
    except Exception:
        return None


def _artifact_type_from_content_type(content_type: str | None) -> str:
    if not content_type:
        return RawArtifactType.OTHER.value
    ct = content_type.lower()
    if "html" in ct:
        return RawArtifactType.HTML.value
    if "json" in ct:
        return RawArtifactType.JSON.value
    if "text" in ct:
        return RawArtifactType.TEXT.value
    return RawArtifactType.OTHER.value


# ── FetchService ──────────────────────────────────────────────────────────────


class FetchService:
    """
    Stateless fetch coordinator. All methods accept a DB session.
    Storage, rate-limiter, and cooldown backends are injected for testability.

    Anti-ban components are lazily resolved if not injected, allowing graceful
    degradation when Redis is unavailable.
    """

    def __init__(
        self,
        storage: RawArtifactStorage | None = None,
        rate_limiter: "DomainRateLimiter | None" = None,
        cooldown_manager: "CooldownManager | None" = None,
    ) -> None:
        self._storage = storage or get_storage()
        self._rate_limiter = rate_limiter
        self._cooldown = cooldown_manager

    def _get_rate_limiter(self) -> "DomainRateLimiter":
        if self._rate_limiter is None:
            from app.discovery.fetch.rate_limit import get_rate_limiter
            self._rate_limiter = get_rate_limiter()
        return self._rate_limiter

    def _get_cooldown(self) -> "CooldownManager":
        if self._cooldown is None:
            from app.discovery.fetch.cooldown import get_cooldown_manager
            self._cooldown = get_cooldown_manager()
        return self._cooldown

    # ── CrawlRun lifecycle ────────────────────────────────────────────────────

    def create_crawl_run(
        self,
        db: Session,
        source_id: str,
        run_type: str = CrawlRunType.SEARCH.value,
        discovery_job_id: uuid.UUID | None = None,
        discovery_job_source_id: uuid.UUID | None = None,
        metadata: dict | None = None,
    ) -> CrawlRun:
        """
        Create a new CrawlRun. Sets status to PENDING; caller transitions to RUNNING.
        """
        now = datetime.utcnow()
        run = CrawlRun(
            source_id=source_id,
            run_type=run_type,
            status=CrawlRunStatus.PENDING.value,
            discovery_job_id=discovery_job_id,
            discovery_job_source_id=discovery_job_source_id,
            started_at=now,
            metadata_json=metadata or {},
        )
        db.add(run)
        db.flush()

        # Transition to RUNNING immediately (single-phase for Phase 1)
        run.status = CrawlRunStatus.RUNNING.value
        db.flush()

        logger.info(
            "crawl_run_created: id=%s source=%s type=%s job_source=%s",
            run.id, source_id, run_type, discovery_job_source_id,
        )
        return run

    def finalize_crawl_run(
        self, db: Session, crawl_run_id: uuid.UUID
    ) -> CrawlRun:
        """
        Compute terminal status from actual fetch_requests states.
        Idempotent: no-op if already terminal.
        """
        run = self._get_run(db, crawl_run_id)
        if run.status in (
            CrawlRunStatus.COMPLETED.value,
            CrawlRunStatus.FAILED.value,
            CrawlRunStatus.PARTIAL.value,
        ):
            return run

        # Recompute counters
        updated = self.update_crawl_run_progress(db, crawl_run_id)

        # Determine terminal status
        if updated.failed_requests == 0:
            terminal = CrawlRunStatus.COMPLETED.value
        elif updated.completed_requests == 0:
            terminal = CrawlRunStatus.FAILED.value
        else:
            terminal = CrawlRunStatus.PARTIAL.value

        db.execute(
            update(CrawlRun)
            .where(CrawlRun.id == crawl_run_id)
            .values(
                status=terminal,
                finished_at=datetime.utcnow(),
                updated_at=datetime.utcnow(),
            )
        )
        db.commit()

        logger.info(
            "crawl_run_finalized: id=%s status=%s completed=%d failed=%d total=%d",
            crawl_run_id, terminal,
            updated.completed_requests, updated.failed_requests, updated.total_requests,
        )
        return self._get_run(db, crawl_run_id)

    def update_crawl_run_progress(
        self, db: Session, crawl_run_id: uuid.UUID
    ) -> CrawlRun:
        """
        Recompute CrawlRun counters from actual FetchRequest states.
        Safe to call multiple times (idempotent).
        """
        total = (
            db.query(func.count(FetchRequest.id))
            .filter(FetchRequest.crawl_run_id == crawl_run_id)
            .scalar()
        ) or 0

        completed = (
            db.query(func.count(FetchRequest.id))
            .filter(
                FetchRequest.crawl_run_id == crawl_run_id,
                FetchRequest.status == FetchRequestStatus.SUCCESS.value,
            )
            .scalar()
        ) or 0

        failed = (
            db.query(func.count(FetchRequest.id))
            .filter(
                FetchRequest.crawl_run_id == crawl_run_id,
                FetchRequest.status.in_([
                    FetchRequestStatus.FAILED.value,
                    FetchRequestStatus.DROPPED.value,
                ]),
            )
            .scalar()
        ) or 0

        db.execute(
            update(CrawlRun)
            .where(CrawlRun.id == crawl_run_id)
            .values(
                total_requests=total,
                completed_requests=completed,
                failed_requests=failed,
                updated_at=datetime.utcnow(),
            )
        )
        db.commit()
        return self._get_run(db, crawl_run_id)

    # ── FetchRequest materialization ──────────────────────────────────────────

    def materialize_fetch_requests(
        self,
        db: Session,
        crawl_run: CrawlRun,
        specs: list[FetchRequestSpec],
        request_type: str = FetchRequestType.SEARCH.value,
    ) -> list[FetchRequest]:
        """
        Convert a list of FetchRequestSpec into persisted FetchRequest rows.
        Skips duplicates using dedupe_key if already present for this crawl_run.
        Returns newly created (or found) FetchRequest rows.
        """
        if not specs:
            return []

        result: list[FetchRequest] = []
        for spec in specs:
            dk = _dedupe_key(spec.url, crawl_run.source_id)

            # Dedup within the same crawl run
            existing = (
                db.query(FetchRequest)
                .filter(
                    FetchRequest.crawl_run_id == crawl_run.id,
                    FetchRequest.dedupe_key == dk,
                )
                .first()
            )
            if existing:
                logger.debug(
                    "fetch_request_dedup_skipped: crawl_run=%s url=%s",
                    crawl_run.id, spec.url,
                )
                result.append(existing)
                continue

            req = FetchRequest(
                crawl_run_id=crawl_run.id,
                source_id=crawl_run.source_id,
                url=spec.url,
                domain=_domain_from_url(spec.url),
                request_type=request_type,
                method=spec.method or "GET",
                requires_browser=spec.requires_browser_rendering,
                priority=5,
                status=FetchRequestStatus.PENDING.value,
                max_retries=3,
                dedupe_key=dk,
                metadata_json=spec.metadata or {},
            )
            db.add(req)
            result.append(req)

        db.flush()

        # Recompute total_requests from DB (robust against dedup and concurrent calls)
        total_count = (
            db.query(func.count(FetchRequest.id))
            .filter(FetchRequest.crawl_run_id == crawl_run.id)
            .scalar()
        ) or 0
        db.execute(
            update(CrawlRun)
            .where(CrawlRun.id == crawl_run.id)
            .values(total_requests=total_count, updated_at=datetime.utcnow())
        )
        db.flush()

        logger.info(
            "fetch_requests_materialized: crawl_run=%s new=%d total=%d",
            crawl_run.id, len(result), total_count,
        )
        return result

    # ── Execution ─────────────────────────────────────────────────────────────

    def execute_and_persist(
        self,
        db: Session,
        fetch_request: FetchRequest,
        headers_override: dict[str, str] | None = None,
    ) -> tuple[FetchResult, RawArtifact | None]:
        """
        Execute the HTTP request for fetch_request with full anti-ban pipeline.

        Flow:
          1. Idempotency guard
          2. [non-stub] Pre-execution: cooldown + rate limit check
          3. [non-stub] Resolve header profile / user-agent
          4. Execute HTTP or stub
          5. Persist FetchResult
          6. Persist RawArtifact (if body non-empty)
          7. [non-stub] Post-execution: update source health, apply cooldowns
          8. Update FetchRequest status
          9. Commit

        Returns (FetchResult, RawArtifact | None).
        For pre-execution denials, returns (synthetic_FetchResult, None)
        with FetchRequest status set to RETRY — the synthetic result is NOT
        persisted to the DB.

        Phase 2: replace _http_fetch() with async Fetcher service call.
        """
        from app.discovery.fetch.policies import PolicyResolver

        # ── 1. Idempotency guard ───────────────────────────────────────────
        if fetch_request.status == FetchRequestStatus.SUCCESS.value:
            existing = self._latest_result(db, fetch_request.id)
            artifact = (
                db.query(RawArtifact)
                .filter(RawArtifact.fetch_result_id == existing.id)
                .first()
            ) if existing else None
            return existing, artifact

        is_stub = _is_stub_request(fetch_request)
        policy = PolicyResolver.get_policy(fetch_request.source_id)

        # ── 2. Pre-execution anti-ban checks (real URLs only) ──────────────
        if not is_stub:
            allowed, deny_reason, wait_secs = self._pre_execution_check(
                fetch_request, policy
            )
            if not allowed:
                return self._handle_denied(db, fetch_request, deny_reason, wait_secs)

        # ── 3. Resolve headers ─────────────────────────────────────────────
        if is_stub:
            request_headers: dict[str, str] = {}
        elif headers_override:
            request_headers = headers_override
        else:
            from app.discovery.fetch.headers import HeaderProfileResolver
            request_headers = HeaderProfileResolver.resolve(
                fetch_request.headers_profile or policy.headers_profile
            )
            logger.debug(
                "header_profile_chosen: req=%s ua=%s...",
                fetch_request.id,
                request_headers.get("User-Agent", "")[:40],
            )

        # ── 4. Mark in-progress and execute ───────────────────────────────
        attempt = fetch_request.retry_count + 1
        now = datetime.utcnow()
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == fetch_request.id)
            .values(status=FetchRequestStatus.IN_PROGRESS.value, started_at=now)
        )
        db.flush()

        if is_stub:
            status_code, headers, body, latency_ms = 200, {}, b"", 0
            classification = ResponseClassifier.classify_stub()
        else:
            # Add bounded human-like pacing jitter before real HTTP calls.
            delay_ms = max(0, int(policy.min_delay_between_requests_ms))
            if delay_ms > 0:
                jitter = random.uniform(0.8, 1.35)
                sleep_s = min(5.0, (delay_ms * jitter) / 1000.0)
                time.sleep(sleep_s)
            status_code, headers, body, latency_ms, classification = _http_fetch(
                fetch_request, request_headers
            )

        content_type = headers.get("content-type") or headers.get("Content-Type")

        # ── 5. Persist FetchResult ─────────────────────────────────────────
        fetch_result = FetchResult(
            fetch_request_id=fetch_request.id,
            status_code=classification.status_code,
            success=classification.success,
            latency_ms=latency_ms,
            content_type=content_type,
            body_size=classification.body_size,
            blocked=classification.blocked,
            error_type=classification.error_type,
            error_message=(classification.error_message or "")[:2000]
            if classification.error_message
            else None,
            attempt=attempt,
            fetched_at=datetime.utcnow(),
        )
        db.add(fetch_result)
        db.flush()

        # ── 6. Persist RawArtifact ─────────────────────────────────────────
        artifact: RawArtifact | None = None
        if body and classification.success:
            artifact = self._persist_artifact(
                db=db,
                fetch_result=fetch_result,
                fetch_request=fetch_request,
                body=body,
                content_type=content_type,
            )

        # ── 7. Post-execution health + cooldown ────────────────────────────
        if not is_stub:
            self._post_execution_update(db, fetch_request, fetch_result, classification, policy)

        # ── 8. Update FetchRequest status ──────────────────────────────────
        finished = datetime.utcnow()
        if classification.success:
            new_status = FetchRequestStatus.SUCCESS.value
        elif classification.retry_recommended and attempt <= fetch_request.max_retries:
            new_status = FetchRequestStatus.RETRY.value
        else:
            new_status = FetchRequestStatus.FAILED.value

        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == fetch_request.id)
            .values(status=new_status, retry_count=attempt, finished_at=finished)
        )
        db.commit()

        if classification.success:
            logger.info(
                "fetch_success: req=%s url=%s status=%d size=%d latency=%dms",
                fetch_request.id, fetch_request.url,
                classification.status_code or 0,
                classification.body_size, latency_ms,
            )
        else:
            logger.warning(
                "fetch_failed: req=%s url=%s error_type=%s attempt=%d/%d",
                fetch_request.id, fetch_request.url,
                classification.error_type, attempt, fetch_request.max_retries,
            )

        return fetch_result, artifact

    # ── Anti-ban helpers ──────────────────────────────────────────────────────

    def _pre_execution_check(
        self,
        fetch_request: FetchRequest,
        policy: "AntiBanPolicy",
    ) -> tuple[bool, str, float]:
        """
        Check cooldown and rate limit before executing.
        Returns (allowed, deny_reason, wait_seconds).
        deny_reason: "cooldown" | "rate_limited" | ""
        """
        domain = fetch_request.domain or ""
        source_id = fetch_request.source_id

        # ── Cooldown check ─────────────────────────────────────────────────
        cooldown_state = self._get_cooldown().get_state(source_id, domain or None)
        if cooldown_state.in_cooldown:
            logger.info(
                "cooldown_honored: source=%s domain=%s remaining=%.0fs req=%s",
                source_id, domain or "global",
                cooldown_state.remaining_seconds, fetch_request.id,
            )
            return False, "cooldown", cooldown_state.remaining_seconds

        # ── Rate limit check ───────────────────────────────────────────────
        rl = self._get_rate_limiter().check_and_consume(
            source_id=source_id,
            domain=domain or source_id,
            requests_per_minute=policy.requests_per_minute,
            requests_per_hour=policy.requests_per_hour,
        )
        if not rl.allowed:
            logger.info(
                "rate_limit_denied: source=%s domain=%s wait=%.1fs req=%s",
                source_id, domain or "global", rl.wait_seconds, fetch_request.id,
            )
            return False, "rate_limited", rl.wait_seconds

        return True, "", 0.0

    def _handle_denied(
        self,
        db: Session,
        fetch_request: FetchRequest,
        deny_reason: str,
        wait_secs: float,
    ) -> tuple[FetchResult, None]:
        """
        Handle pre-execution denial (rate limit or cooldown).
        Sets FetchRequest to RETRY.
        Returns a synthetic (un-persisted) FetchResult for caller inspection.
        """
        classification = ResponseClassifier.classify_denied(deny_reason, wait_secs)

        # Update FetchRequest to RETRY without creating a DB FetchResult
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == fetch_request.id)
            .values(status=FetchRequestStatus.RETRY.value)
        )
        db.flush()

        # Synthetic FetchResult (NOT added to session)
        synthetic = FetchResult(
            fetch_request_id=fetch_request.id,
            status_code=classification.status_code,
            success=False,
            latency_ms=0,
            blocked=classification.blocked,
            error_type=classification.error_type,
            error_message=classification.error_message,
            attempt=fetch_request.retry_count + 1,
            fetched_at=datetime.utcnow(),
        )
        return synthetic, None

    def _post_execution_update(
        self,
        db: Session,
        fetch_request: FetchRequest,
        fetch_result: FetchResult,
        classification: ClassifiedResponse,
        policy: "AntiBanPolicy",
    ) -> None:
        """
        Update source health stats and apply cooldown policies after execution.
        Errors here are silently logged (never fail the fetch execution).
        """
        from app.discovery.fetch.health import SourceHealthService

        source_id = fetch_request.source_id
        domain = fetch_request.domain  # may be None

        try:
            if fetch_result.success:
                SourceHealthService.record_success(
                    db, source_id, domain, fetch_result.latency_ms or 0
                )
            else:
                SourceHealthService.record_failure(
                    db, source_id, domain,
                    fetch_result.error_type or FetchErrorType.UNKNOWN.value,
                    fetch_result.latency_ms or 0,
                )

                # Apply domain + source cooldown on severe outcomes
                error_type = fetch_result.error_type or ""

                if error_type == FetchErrorType.BLOCKED.value:
                    duration = policy.cooldown_on_block
                    self._get_cooldown().apply_block_cooldown(
                        source_id, duration, domain=domain
                    )
                    SourceHealthService.apply_cooldown(
                        db, source_id, domain, duration
                    )
                    logger.warning(
                        "cooldown_applied: source=%s domain=%s reason=blocked "
                        "duration=%ds req=%s",
                        source_id, domain or "global", duration, fetch_request.id,
                    )

                elif error_type == FetchErrorType.RATE_LIMITED.value:
                    duration = max(
                        policy.cooldown_on_rate_limit,
                        classification.suggested_wait_seconds,
                    )
                    self._get_cooldown().set_cooldown(source_id, duration, domain=domain)
                    SourceHealthService.apply_cooldown(
                        db, source_id, domain, duration
                    )
                    logger.warning(
                        "cooldown_applied: source=%s domain=%s reason=rate_limited "
                        "duration=%ds req=%s",
                        source_id, domain or "global", duration, fetch_request.id,
                    )

        except Exception as exc:
            # Health updates are non-critical — never fail the fetch because of them
            logger.warning(
                "post_execution_health_update_error: req=%s source=%s error=%s",
                fetch_request.id, source_id, exc,
            )

    # ── Response reconstruction ───────────────────────────────────────────────

    def reconstruct_raw_response(
        self,
        fetch_request: FetchRequest,
        fetch_result: FetchResult,
        artifact: RawArtifact | None,
    ) -> RawResponse:
        """
        Reconstruct a RawResponse from persisted fetch data.
        This is what adapters receive for parsing — identical contract to the old
        in-memory RawResponse but now backed by stored artifacts.

        If artifact is None (empty or stub response), body = b"".
        """
        body = b""
        if artifact is not None:
            try:
                body = self._storage.load(artifact.storage_path)
            except FileNotFoundError:
                logger.warning(
                    "artifact_not_found: id=%s path=%s — using empty body",
                    artifact.id, artifact.storage_path,
                )

        return RawResponse(
            status_code=fetch_result.status_code or (200 if fetch_result.success else 0),
            headers={"content-type": fetch_result.content_type or ""},
            body=body,
            fetched_at=fetch_result.fetched_at,
            source_url=fetch_request.url,
            fetch_duration_ms=fetch_result.latency_ms or 0,
            metadata=fetch_request.metadata_json or {},
        )

    # ── Private helpers ───────────────────────────────────────────────────────

    def _persist_artifact(
        self,
        db: Session,
        fetch_result: FetchResult,
        fetch_request: FetchRequest,
        body: bytes,
        content_type: str | None,
    ) -> RawArtifact:
        """Save body to storage and create a RawArtifact row."""
        ref: ArtifactRef = self._storage.save(
            body=body,
            source_id=fetch_request.source_id,
            crawl_run_id=str(fetch_request.crawl_run_id),
            fetch_request_id=str(fetch_request.id),
            content_type=content_type,
        )

        artifact = RawArtifact(
            fetch_result_id=fetch_result.id,
            source_id=fetch_request.source_id,
            artifact_type=_artifact_type_from_content_type(content_type),
            storage_backend=ref.storage_backend,
            storage_path=ref.storage_path,
            checksum=ref.checksum,
            content_type=content_type,
            size_bytes=ref.size_bytes,
        )
        db.add(artifact)
        db.flush()

        logger.debug(
            "raw_artifact_stored: id=%s path=%s size=%d backend=%s",
            artifact.id, ref.storage_path, ref.size_bytes, ref.storage_backend,
        )
        return artifact

    @staticmethod
    def _get_run(db: Session, crawl_run_id: uuid.UUID) -> CrawlRun:
        run = db.query(CrawlRun).filter(CrawlRun.id == crawl_run_id).first()
        if not run:
            raise ValueError(f"CrawlRun {crawl_run_id} not found")
        return run

    @staticmethod
    def _latest_result(
        db: Session, fetch_request_id: uuid.UUID
    ) -> FetchResult | None:
        return (
            db.query(FetchResult)
            .filter(FetchResult.fetch_request_id == fetch_request_id)
            .order_by(FetchResult.fetched_at.desc())
            .first()
        )


# ── Module-level singleton factory ────────────────────────────────────────────

_fetch_service: FetchService | None = None


def get_fetch_service(
    storage: RawArtifactStorage | None = None,
    rate_limiter: Any | None = None,
    cooldown_manager: Any | None = None,
) -> FetchService:
    """
    Return a module-level FetchService instance.
    Pass storage/rate_limiter/cooldown_manager to override backends (useful in tests).
    """
    global _fetch_service
    if storage is not None or rate_limiter is not None or cooldown_manager is not None:
        return FetchService(
            storage=storage,
            rate_limiter=rate_limiter,
            cooldown_manager=cooldown_manager,
        )
    if _fetch_service is None:
        _fetch_service = FetchService()
    return _fetch_service


# ── HTTP execution ────────────────────────────────────────────────────────────


def _http_fetch(
    fetch_request: FetchRequest,
    request_headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes, int, ClassifiedResponse]:
    """
    Execute a real HTTP request using httpx.

    `request_headers` are resolved by FetchService (HeaderProfileResolver) before
    calling this function. Do not resolve headers here — keep this function pure
    HTTP execution.

    Returns (status_code, resp_headers, body, latency_ms, classification).

    Phase 2 extension points:
    - Proxy routing: inject proxy URL from pool per domain policy
    - Browser routing: check fetch_request.requires_browser → Playwright
    - Cookie jar: per-domain session management
    - Request body: add for POST/PUT fetch types
    """
    url = fetch_request.url
    method = fetch_request.method or "GET"
    timeout = 30.0  # Phase 2: source-policy driven timeout

    # Merge caller-supplied headers with minimal fallback
    # The caller (FetchService) already resolved HeaderProfileResolver
    effective_headers: dict[str, str] = {
        "Accept": "text/html,application/xhtml+xml,application/json,*/*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if request_headers:
        effective_headers.update(request_headers)

    start = time.monotonic()
    try:
        with httpx.Client(
            timeout=timeout,
            follow_redirects=True,
            headers=effective_headers,
        ) as client:
            response = client.request(method=method, url=url)

        latency_ms = int((time.monotonic() - start) * 1000)
        body = response.content
        resp_headers = dict(response.headers)
        classification = ResponseClassifier.classify_http(
            status_code=response.status_code,
            headers=resp_headers,
            body=body,
            latency_ms=latency_ms,
            source_url=url,
        )
        return response.status_code, resp_headers, body, latency_ms, classification

    except Exception as exc:
        latency_ms = int((time.monotonic() - start) * 1000)
        logger.warning(
            "http_fetch_exception: url=%s error=%s latency=%dms",
            url, exc, latency_ms,
        )
        classification = ResponseClassifier.classify_exception(exc)
        return 0, {}, b"", latency_ms, classification
