"""
DiscoveryOrchestrator

Coordinates the full lifecycle of a DiscoveryJob:
- Fan-out: dispatch source tasks to Celery
- State transitions: explicit, guarded, idempotent
- Fan-in: aggregate results, update counters atomically
- Progress refresh: recompute counters from DB state
- Finalization: compute terminal job status
- Watchdog: detect and recover stuck jobs

Architecture rules enforced here:
- Orchestrator NEVER calls adapters directly (workers do that).
- Orchestrator NEVER performs HTTP requests.
- Orchestrator NEVER parses or normalizes data.
- All heavy work is delegated via Celery queues.
- Every public method is safe to call multiple times (idempotent).
- State transitions are validated before DB writes.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta

from sqlalchemy import case, func, update
from sqlalchemy.orm import Session

from app.discovery.adapters.base import AdapterError, AdapterErrorCode, DiscoveredCandidate
from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
from app.discovery.models.job_result import DiscoveryJobResult, NormalizationStatus
from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
from app.core.queues import Q_DISCOVERY, Q_FETCH, Q_NORMALIZE, Q_VERIFICATION
from app.discovery.services.state_machine import (
    SOURCE_ACTIVE_STATUSES,
    SOURCE_FAILURE_STATUSES,
    SOURCE_SUCCESS_STATUSES,
    SOURCE_TERMINAL_STATUSES,
    JOB_TERMINAL_STATUSES,
    InvalidTransitionError,
    validate_job_transition,
    validate_source_transition,
)

logger = logging.getLogger(__name__)

# ── Retry policy table ────────────────────────────────────────────────────────
# Orchestrator applies; adapter only declares is_retryable.
# Keys: AdapterErrorCode string values.

_RETRY_POLICY: dict[str, dict] = {
    AdapterErrorCode.RATE_LIMITED.value: {
        "max_retries": 5,
        "countdown_seconds": 30,
        "use_proxy": False,
    },
    AdapterErrorCode.BLOCKED.value: {
        "max_retries": 3,
        "countdown_seconds": 60,
        "use_proxy": True,
    },
    AdapterErrorCode.TIMEOUT.value: {
        "max_retries": 3,
        "countdown_seconds": 30,
        "use_proxy": False,
    },
    AdapterErrorCode.AUTH_ERROR.value: {
        "max_retries": 1,
        "countdown_seconds": 5,
        "use_proxy": False,
    },
    AdapterErrorCode.UNKNOWN.value: {
        "max_retries": 2,
        "countdown_seconds": 60,
        "use_proxy": False,
    },
    # No retry:
    AdapterErrorCode.PARSE_ERROR.value: {
        "max_retries": 0,
        "countdown_seconds": 0,
        "use_proxy": False,
    },
    AdapterErrorCode.NOT_FOUND.value: {
        "max_retries": 0,
        "countdown_seconds": 0,
        "use_proxy": False,
    },
    AdapterErrorCode.EMPTY_RESULT.value: {
        "max_retries": 0,
        "countdown_seconds": 0,
        "use_proxy": False,
    },
}


class DiscoveryOrchestrator:
    """
    Stateless coordinator — all state lives in the DB.
    Every method takes a Session; nothing stored on the instance.
    """

    # ═══════════════════════════════════════════════════════════════════════
    # PUBLIC API — Called by tasks and service layer
    # ═══════════════════════════════════════════════════════════════════════

    def start_job(self, db: Session, job_id: uuid.UUID) -> int:
        """
        Entry point called immediately after job creation.
        Validates job is in PENDING state, fans out source tasks, transitions to RUNNING.

        Returns:
            Number of source tasks dispatched.

        Raises:
            ValueError: If job not found.
            InvalidTransitionError: If job is not in a dispatchable state.
        """
        job = self._get_job(db, job_id)

        if job.status not in (
            DiscoveryJobStatus.PENDING.value,
            DiscoveryJobStatus.STUCK.value,
        ):
            logger.warning(
                "start_job skipped: job=%s already in status=%s",
                job_id, job.status,
            )
            return 0

        return self.dispatch_source_tasks(db, job_id)

    def dispatch_source_tasks(self, db: Session, job_id: uuid.UUID) -> int:
        """
        Fan-out: dispatch all PENDING sources to the fetch queue.
        Atomically transitions the job to RUNNING after dispatch.

        Returns:
            Number of tasks successfully dispatched.
        """
        job = self._get_job(db, job_id)

        pending_sources = (
            db.query(DiscoveryJobSource)
            .filter(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status == DiscoveryJobSourceStatus.PENDING.value,
            )
            .all()
        )

        if not pending_sources:
            logger.info(
                "dispatch_source_tasks: no pending sources for job=%s, finalizing",
                job_id,
            )
            self._finalize_job(db, job)
            return 0

        dispatched = 0
        for job_source in pending_sources:
            task_id = self._dispatch_single_source_task(db, job, job_source)
            if task_id:
                dispatched += 1

        # Transition job to RUNNING.
        # Works for both initial dispatch (PENDING) and recovery dispatch (STUCK/RUNNING).
        now = datetime.utcnow()
        db.execute(
            update(DiscoveryJob)
            .where(DiscoveryJob.id == job_id)
            .values(
                status=DiscoveryJobStatus.RUNNING.value,
                active_sources=dispatched,
                updated_at=now,
            )
        )
        # Set started_at only on the first dispatch
        db.execute(
            update(DiscoveryJob)
            .where(DiscoveryJob.id == job_id, DiscoveryJob.started_at.is_(None))
            .values(started_at=now)
        )
        db.commit()

        logger.info(
            "dispatch_source_tasks: job=%s dispatched=%d source tasks",
            job_id, dispatched,
        )
        return dispatched

    def mark_source_running(
        self,
        db: Session,
        job_source_id: uuid.UUID,
        celery_task_id: str | None = None,
    ) -> None:
        """
        Transition a source from QUEUED/PENDING → RUNNING.
        Called at the start of run_discovery_source worker.
        Idempotent: no-op if already past RUNNING.
        """
        job_source = self._get_job_source(db, job_source_id)

        if job_source.status in SOURCE_TERMINAL_STATUSES:
            logger.info(
                "mark_source_running skipped: job_source=%s already terminal (%s)",
                job_source_id, job_source.status,
            )
            return

        if job_source.status == DiscoveryJobSourceStatus.RUNNING.value:
            return  # Already running, no-op

        now = datetime.utcnow()
        updates: dict = {
            "status": DiscoveryJobSourceStatus.RUNNING.value,
            "started_at": now,
        }
        if celery_task_id:
            updates["celery_task_id"] = celery_task_id

        db.execute(
            update(DiscoveryJobSource)
            .where(
                DiscoveryJobSource.id == job_source_id,
                DiscoveryJobSource.status.notin_(SOURCE_TERMINAL_STATUSES),
            )
            .values(**updates)
        )
        db.commit()

        logger.debug("mark_source_running: job_source=%s", job_source_id)

    def mark_source_fetching(self, db: Session, job_source_id: uuid.UUID) -> None:
        """Transition RUNNING → FETCHING. No-op if already past this stage."""
        self._set_source_status(
            db, job_source_id,
            DiscoveryJobSourceStatus.FETCHING.value,
            guard_terminal=True,
        )

    def mark_source_parsing(self, db: Session, job_source_id: uuid.UUID) -> None:
        """Transition FETCHING → PARSING. No-op if already past this stage."""
        self._set_source_status(
            db, job_source_id,
            DiscoveryJobSourceStatus.PARSING.value,
            guard_terminal=True,
        )

    def mark_source_normalizing(self, db: Session, job_source_id: uuid.UUID) -> None:
        """Transition PARSING → NORMALIZING. No-op if already past this stage."""
        self._set_source_status(
            db, job_source_id,
            DiscoveryJobSourceStatus.NORMALIZING.value,
            guard_terminal=True,
        )

    def mark_source_completed(
        self,
        db: Session,
        job_source_id: uuid.UUID,
        candidates: list[DiscoveredCandidate],
        fetch_duration_ms: int = 0,
        parse_duration_ms: int = 0,
        parsed_companies: list | None = None,
    ) -> None:
        """
        Fan-in: handle successful source execution.
        Persists DiscoveryJobResult rows with budget enforcement.
        Updates job counters atomically.
        Triggers normalization via new parsed-company pipeline when
        parsed_companies is provided, falling back to legacy batch otherwise.
        Calls finalize_job_if_ready.
        Idempotent: no-op if source already terminal.

        parsed_companies: list[ParsedCompany] produced by ParsePersistenceService.
          When provided, each ParsedCompany row gets a linked DiscoveryJobResult
          and normalize_and_merge_parsed_company is dispatched per row.
          When None/empty, legacy normalize_discovery_candidates is used.
        """
        job_source = self._get_job_source(db, job_source_id)

        if job_source.status in SOURCE_TERMINAL_STATUSES:
            logger.info(
                "mark_source_completed: job_source=%s already terminal (%s), skipping",
                job_source_id, job_source.status,
            )
            return

        job = self._get_job(db, job_source.job_id)

        # Build a source_record_id → ParsedCompany mapping for result linkage
        parsed_by_record_id: dict[str, object] = {}
        if parsed_companies:
            for pc in parsed_companies:
                if pc.external_id:
                    parsed_by_record_id[pc.external_id] = pc

        # Budget enforcement: cap candidates to remaining job budget
        remaining = max(0, job.max_total_results - job.result_count)
        capped = candidates[:remaining] if remaining > 0 else []

        if len(candidates) > len(capped):
            logger.info(
                "budget_cap: job=%s job_source=%s original=%d capped=%d",
                job.id, job_source_id, len(candidates), len(capped),
            )

        # Persist result rows (idempotent: skip if source_record_id already exists)
        now = datetime.utcnow()
        result_rows: list[DiscoveryJobResult] = []
        seen_record_ids: set[str] = set()

        for candidate in capped:
            # Soft dedup within this batch
            if candidate.source_record_id and candidate.source_record_id in seen_record_ids:
                continue

            # Dedup against existing results for this source
            if candidate.source_record_id:
                exists = (
                    db.query(DiscoveryJobResult.id)
                    .filter(
                        DiscoveryJobResult.job_source_id == job_source_id,
                        DiscoveryJobResult.source_record_id == candidate.source_record_id,
                    )
                    .first()
                )
                if exists:
                    continue
                seen_record_ids.add(candidate.source_record_id)

            # Link to ParsedCompany if available
            linked_pc = parsed_by_record_id.get(candidate.source_record_id or "")
            parsed_company_id = str(linked_pc.id) if linked_pc else None

            row = DiscoveryJobResult(
                job_id=job.id,
                job_source_id=job_source_id,
                source_id=candidate.source_id,
                source_record_id=candidate.source_record_id,
                candidate_data=candidate.to_dict(),
                normalization_status=NormalizationStatus.PENDING.value,
                parsed_company_id=parsed_company_id,
            )
            db.add(row)
            result_rows.append(row)

        db.flush()

        # Update source to SUCCESS
        job_source.status = DiscoveryJobSourceStatus.SUCCESS.value
        job_source.raw_result_count = len(candidates)
        job_source.normalized_result_count = 0
        job_source.fetch_duration_ms = fetch_duration_ms
        job_source.parse_duration_ms = parse_duration_ms
        job_source.completed_at = now

        # Atomic job counter updates
        db.execute(
            update(DiscoveryJob)
            .where(DiscoveryJob.id == job.id)
            .values(
                result_count=DiscoveryJob.result_count + len(result_rows),
                completed_sources=DiscoveryJob.completed_sources + 1,
                active_sources=case(
                    (DiscoveryJob.active_sources > 0, DiscoveryJob.active_sources - 1),
                    else_=0,
                ),
                updated_at=now,
            )
        )
        db.commit()

        logger.info(
            "mark_source_completed: job=%s source=%s raw=%d persisted=%d parsed=%d",
            job.id, job_source.source_id, len(candidates), len(result_rows),
            len(parsed_companies) if parsed_companies else 0,
        )

        # Trigger normalization — new per-ParsedCompany path when available
        if parsed_companies:
            self._trigger_normalization_v2(
                job_id=str(job.id),
                job_source_id=str(job_source_id),
                parsed_companies=parsed_companies,
            )
        elif result_rows:
            # Legacy fallback: normalize via candidate_data JSON blobs
            self._trigger_normalization(
                job_id=str(job.id),
                job_source_id=str(job_source_id),
                result_ids=[str(r.id) for r in result_rows],
            )

        # Trigger periodic status refresh
        self._trigger_refresh(str(job.id))

        # Check if all sources are done
        db.refresh(job)
        self.finalize_job_if_ready(db, job.id)

    def mark_source_failed(
        self,
        db: Session,
        job_source_id: uuid.UUID,
        error: AdapterError,
    ) -> None:
        """
        Handle source execution failure.
        Applies retry policy: schedules retry if eligible, else marks terminal.
        Updates job counters.
        Idempotent: no-op if source already terminal.
        """
        job_source = self._get_job_source(db, job_source_id)

        if job_source.status in SOURCE_TERMINAL_STATUSES:
            logger.info(
                "mark_source_failed: job_source=%s already terminal (%s), skipping",
                job_source_id, job_source.status,
            )
            return

        error_code = str(error.error_code)  # works for both str-enum and plain str
        policy = _RETRY_POLICY.get(error_code, _RETRY_POLICY[AdapterErrorCode.UNKNOWN.value])

        # Special handling for non-error outcomes
        if error_code == AdapterErrorCode.EMPTY_RESULT.value:
            # Empty = success with zero candidates
            self.mark_source_completed(
                db, job_source_id, candidates=[], fetch_duration_ms=0, parse_duration_ms=0
            )
            return

        if error_code == AdapterErrorCode.PARSE_ERROR.value:
            logger.error(
                "PARSE_ERROR: source=%s job_source=%s — adapter contract broken, alert required",
                job_source.source_id, job_source_id,
            )
            # TODO: emit metric/alert here (Phase 3)

        # Increment attempt counter and store error
        new_retry_count = job_source.retry_count + 1
        can_retry = (
            error.is_retryable
            and new_retry_count <= min(job_source.max_retries, policy["max_retries"])
        )

        now = datetime.utcnow()
        job_source.error_code = error_code
        job_source.error_message = error.message[:2000] if error.message else None
        job_source.retry_count = new_retry_count

        if can_retry:
            countdown = policy["countdown_seconds"]
            use_proxy = policy.get("use_proxy", False)

            # Map error to appropriate retry-state
            if error_code == AdapterErrorCode.RATE_LIMITED.value:
                retry_status = DiscoveryJobSourceStatus.RATE_LIMITED.value
            elif error_code == AdapterErrorCode.BLOCKED.value:
                retry_status = DiscoveryJobSourceStatus.BLOCKED.value
            else:
                retry_status = DiscoveryJobSourceStatus.QUEUED.value

            job_source.status = retry_status
            job_source.next_retry_at = datetime.utcnow() + timedelta(seconds=countdown)
            job_source.queued_at = now
            db.commit()

            logger.info(
                "retry_scheduled: job_source=%s source=%s attempt=%d countdown=%ds proxy=%s",
                job_source_id, job_source.source_id,
                new_retry_count, countdown, use_proxy,
            )
            self._dispatch_retry(
                job_source=job_source,
                job_id=str(job_source.job_id),
                use_proxy=use_proxy,
                countdown=countdown,
            )

        else:
            # Terminal failure
            if new_retry_count > min(job_source.max_retries, policy["max_retries"]):
                terminal_status = DiscoveryJobSourceStatus.EXHAUSTED.value
            elif error_code == AdapterErrorCode.PARSE_ERROR.value:
                terminal_status = DiscoveryJobSourceStatus.PARSE_ERROR.value
            else:
                terminal_status = DiscoveryJobSourceStatus.FAILED.value

            job_source.status = terminal_status
            job_source.completed_at = now

            db.execute(
                update(DiscoveryJob)
                .where(DiscoveryJob.id == job_source.job_id)
                .values(
                    failed_sources=DiscoveryJob.failed_sources + 1,
                    active_sources=case(
                        (DiscoveryJob.active_sources > 0, DiscoveryJob.active_sources - 1),
                        else_=0,
                    ),
                    updated_at=now,
                )
            )
            db.commit()

            logger.warning(
                "source_failed_terminal: job_source=%s source=%s status=%s error=%s attempts=%d",
                job_source_id, job_source.source_id,
                terminal_status, error_code, new_retry_count,
            )

            # Check if job should be finalized
            self.finalize_job_if_ready(db, job_source.job_id)

    def refresh_job_progress(self, db: Session, job_id: uuid.UUID) -> DiscoveryJob:
        """
        Recompute all job counters by querying actual DB state.
        Safe to call multiple times — idempotent.

        This is the authoritative counter source for recovery scenarios.
        Normal execution uses atomic increments; this is the reconciliation path.

        Returns:
            Refreshed DiscoveryJob instance.
        """
        # Compute source counts grouped by status category
        completed_count = (
            db.query(func.count(DiscoveryJobSource.id))
            .filter(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status.in_(SOURCE_SUCCESS_STATUSES),
            )
            .scalar()
        ) or 0

        failed_count = (
            db.query(func.count(DiscoveryJobSource.id))
            .filter(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status.in_(SOURCE_FAILURE_STATUSES),
            )
            .scalar()
        ) or 0

        # Skipped counts as neither success nor failure for progress
        skipped_count = (
            db.query(func.count(DiscoveryJobSource.id))
            .filter(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status == DiscoveryJobSourceStatus.SKIPPED.value,
            )
            .scalar()
        ) or 0

        active_count = (
            db.query(func.count(DiscoveryJobSource.id))
            .filter(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status.in_(SOURCE_ACTIVE_STATUSES),
            )
            .scalar()
        ) or 0

        total_count = (
            db.query(func.count(DiscoveryJobSource.id))
            .filter(DiscoveryJobSource.job_id == job_id)
            .scalar()
        ) or 0

        # Total results from actual result rows (not cached counter)
        result_count = (
            db.query(func.count(DiscoveryJobResult.id))
            .filter(DiscoveryJobResult.job_id == job_id)
            .scalar()
        ) or 0

        now = datetime.utcnow()
        db.execute(
            update(DiscoveryJob)
            .where(DiscoveryJob.id == job_id)
            .values(
                total_sources=total_count,
                completed_sources=completed_count,
                failed_sources=failed_count,
                active_sources=active_count,
                result_count=result_count,
                updated_at=now,
            )
        )
        db.commit()

        job = self._get_job(db, job_id)
        logger.debug(
            "refresh_job_progress: job=%s total=%d completed=%d failed=%d active=%d results=%d",
            job_id, total_count, completed_count, failed_count, active_count, result_count,
        )
        return job

    def finalize_job_if_ready(self, db: Session, job_id: uuid.UUID) -> bool:
        """
        Check if all sources have reached terminal state.
        If yes, compute and apply the final job status.

        Idempotent: no-op if job is already terminal.

        Returns:
            True if finalization was applied, False otherwise.
        """
        job = self._get_job(db, job_id)

        if job.status in JOB_TERMINAL_STATUSES:
            return False  # Already finalized

        if not self._all_sources_terminal(db, job_id, job.total_sources):
            return False  # Still in-flight sources

        self._finalize_job(db, job)
        return True

    # ═══════════════════════════════════════════════════════════════════════
    # WATCHDOG
    # ═══════════════════════════════════════════════════════════════════════

    def detect_stuck_jobs(
        self,
        db: Session,
        stuck_threshold_minutes: int = 30,
    ) -> list[uuid.UUID]:
        """
        Identify jobs in RUNNING state with no updates past the threshold.
        Marks them as STUCK. Caller decides on recovery.

        Returns:
            List of stuck job IDs.
        """
        threshold = datetime.utcnow() - timedelta(minutes=stuck_threshold_minutes)

        stuck_jobs = (
            db.query(DiscoveryJob)
            .filter(
                DiscoveryJob.status == DiscoveryJobStatus.RUNNING.value,
                DiscoveryJob.updated_at < threshold,
            )
            .all()
        )

        stuck_ids = [j.id for j in stuck_jobs]
        if stuck_ids:
            logger.warning(
                "watchdog: detected %d stuck jobs: %s",
                len(stuck_ids),
                [str(j) for j in stuck_ids],
            )
            db.execute(
                update(DiscoveryJob)
                .where(DiscoveryJob.id.in_(stuck_ids))
                .values(status=DiscoveryJobStatus.STUCK.value, updated_at=datetime.utcnow())
            )
            db.commit()

        return stuck_ids

    def recover_stuck_job(self, db: Session, job_id: uuid.UUID) -> int:
        """
        Re-dispatch stalled sources for a STUCK job.
        Resets QUEUED/RUNNING/FETCHING/PARSING sources to PENDING for re-dispatch.

        Returns:
            Number of tasks re-dispatched.
        """
        job = self._get_job(db, job_id)
        if job.status not in (
            DiscoveryJobStatus.STUCK.value,
            DiscoveryJobStatus.FAILED.value,
            DiscoveryJobStatus.PARTIAL.value,
        ):
            logger.info(
                "recover_stuck_job: job=%s not in recoverable state (%s)",
                job_id, job.status,
            )
            return 0

        # Reset job to RUNNING
        db.execute(
            update(DiscoveryJob)
            .where(DiscoveryJob.id == job_id)
            .values(status=DiscoveryJobStatus.RUNNING.value, updated_at=datetime.utcnow())
        )

        # Reset in-flight sources to PENDING for re-dispatch
        stalled_statuses = [
            DiscoveryJobSourceStatus.QUEUED.value,
            DiscoveryJobSourceStatus.RUNNING.value,
            DiscoveryJobSourceStatus.FETCHING.value,
            DiscoveryJobSourceStatus.PARSING.value,
            DiscoveryJobSourceStatus.NORMALIZING.value,
        ]
        db.execute(
            update(DiscoveryJobSource)
            .where(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status.in_(stalled_statuses),
            )
            .values(
                status=DiscoveryJobSourceStatus.PENDING.value,
                celery_task_id=None,
            )
        )
        db.commit()

        dispatched = self.dispatch_source_tasks(db, job_id)
        logger.info(
            "recover_stuck_job: job=%s re-dispatched=%d tasks", job_id, dispatched
        )
        return dispatched

    # ═══════════════════════════════════════════════════════════════════════
    # PRIVATE HELPERS
    # ═══════════════════════════════════════════════════════════════════════

    def _dispatch_single_source_task(
        self,
        db: Session,
        job: DiscoveryJob,
        job_source: DiscoveryJobSource,
    ) -> str | None:
        """
        Queue one source task. Updates job_source to QUEUED.
        Returns Celery task_id, or None if dispatch failed.
        """
        try:
            from app.discovery.workers.discovery_tasks import run_discovery_source

            result = run_discovery_source.apply_async(
                kwargs={
                    "job_source_id": str(job_source.id),
                    "use_proxy": False,
                },
                priority=job.priority,
                queue=Q_FETCH,
            )

            now = datetime.utcnow()
            db.execute(
                update(DiscoveryJobSource)
                .where(
                    DiscoveryJobSource.id == job_source.id,
                    DiscoveryJobSource.status == DiscoveryJobSourceStatus.PENDING.value,
                )
                .values(
                    status=DiscoveryJobSourceStatus.QUEUED.value,
                    celery_task_id=result.id,
                    queued_at=now,
                )
            )

            logger.debug(
                "dispatched: job=%s source=%s task_id=%s",
                job.id, job_source.source_id, result.id,
            )
            return result.id

        except Exception as exc:
            logger.error(
                "dispatch_failed: job=%s source=%s error=%s",
                job.id, job_source.source_id, exc,
            )
            job_source.status = DiscoveryJobSourceStatus.FAILED.value
            job_source.error_message = f"Dispatch error: {exc}"
            job_source.completed_at = datetime.utcnow()
            db.flush()
            return None

    def _set_source_status(
        self,
        db: Session,
        job_source_id: uuid.UUID,
        new_status: str,
        guard_terminal: bool = True,
    ) -> None:
        """Update source status. Skips update if source is already terminal."""
        where = [DiscoveryJobSource.id == job_source_id]
        if guard_terminal:
            where.append(DiscoveryJobSource.status.notin_(SOURCE_TERMINAL_STATUSES))

        db.execute(
            update(DiscoveryJobSource)
            .where(*where)
            .values(status=new_status)
        )
        db.commit()

    def _finalize_job(self, db: Session, job: DiscoveryJob) -> None:
        """
        Set terminal status on a job.
        Guard: no-op if already terminal.
        """
        if job.status in JOB_TERMINAL_STATUSES:
            return

        db.refresh(job)  # ensure fresh counters
        final_status = self._compute_final_status(job)
        now = datetime.utcnow()

        db.execute(
            update(DiscoveryJob)
            .where(
                DiscoveryJob.id == job.id,
                DiscoveryJob.status.notin_(JOB_TERMINAL_STATUSES),
            )
            .values(
                status=final_status,
                completed_at=now,
                active_sources=0,
                updated_at=now,
            )
        )
        db.commit()

        logger.info(
            "job_finalized: job=%s status=%s results=%d sources(ok=%d,fail=%d,total=%d)",
            job.id, final_status,
            job.result_count, job.completed_sources,
            job.failed_sources, job.total_sources,
        )

        # Trigger async verification (fire-and-forget)
        self._trigger_verification(str(job.id))

    @staticmethod
    def _compute_final_status(job: DiscoveryJob) -> str:
        """
        COMPLETED  — all sources succeeded (or skipped)
        PARTIAL    — mix of success and failure
        FAILED     — all sources failed
        """
        if job.failed_sources == 0:
            return DiscoveryJobStatus.COMPLETED.value
        if job.completed_sources == 0:
            return DiscoveryJobStatus.FAILED.value
        return DiscoveryJobStatus.PARTIAL.value

    @staticmethod
    def _all_sources_terminal(
        db: Session,
        job_id: uuid.UUID,
        total_sources: int,
    ) -> bool:
        if total_sources == 0:
            return True
        terminal_count = (
            db.query(func.count(DiscoveryJobSource.id))
            .filter(
                DiscoveryJobSource.job_id == job_id,
                DiscoveryJobSource.status.in_(SOURCE_TERMINAL_STATUSES),
            )
            .scalar()
        ) or 0
        return terminal_count >= total_sources

    # ── Async triggers (fire-and-forget) ──────────────────────────────────────

    @staticmethod
    def _trigger_normalization(
        job_id: str,
        job_source_id: str,
        result_ids: list[str],
    ) -> None:
        """Legacy normalization path — dispatches normalize_discovery_candidates."""
        try:
            from app.discovery.workers.discovery_tasks import normalize_discovery_candidates
            normalize_discovery_candidates.apply_async(
                kwargs={
                    "job_id": job_id,
                    "job_source_id": job_source_id,
                    "result_ids": result_ids,
                },
                queue=Q_NORMALIZE,
            )
        except Exception as exc:
            logger.error(
                "trigger_normalization_failed: job=%s error=%s", job_id, exc
            )

    @staticmethod
    def _trigger_normalization_v2(
        job_id: str,
        job_source_id: str,
        parsed_companies: list,
    ) -> None:
        """
        New normalization path — dispatches normalize_and_merge_parsed_company
        per ParsedCompany row.

        Each task independently normalizes, matches, and merges one company.
        This allows parallel processing and per-company retry.
        """
        try:
            from app.discovery.merge.tasks import normalize_and_merge_parsed_company

            for pc in parsed_companies:
                normalize_and_merge_parsed_company.apply_async(
                    kwargs={
                        "parsed_company_id": str(pc.id),
                        "discovery_job_id": job_id,
                        "discovery_job_source_id": job_source_id,
                    },
                    queue=Q_NORMALIZE,
                )
            logger.info(
                "trigger_normalization_v2: job=%s source=%s dispatched=%d",
                job_id, job_source_id, len(parsed_companies),
            )
        except Exception as exc:
            logger.error(
                "trigger_normalization_v2_failed: job=%s error=%s", job_id, exc
            )

    @staticmethod
    def _trigger_verification(job_id: str) -> None:
        try:
            from app.discovery.workers.discovery_tasks import trigger_verification_task
            trigger_verification_task.apply_async(
                kwargs={"job_id": job_id},
                queue=Q_VERIFICATION,
            )
        except Exception as exc:
            logger.error(
                "trigger_verification_failed: job=%s error=%s", job_id, exc
            )

    @staticmethod
    def _trigger_refresh(job_id: str) -> None:
        """Dispatch an async job progress refresh. Non-blocking."""
        try:
            from app.discovery.workers.discovery_tasks import refresh_discovery_job_status
            refresh_discovery_job_status.apply_async(
                kwargs={"job_id": job_id},
                queue=Q_DISCOVERY,
                countdown=2,  # slight delay to let DB commit propagate
            )
        except Exception as exc:
            logger.warning(
                "trigger_refresh_failed: job=%s error=%s", job_id, exc
            )

    @staticmethod
    def _dispatch_retry(
        job_source: DiscoveryJobSource,
        job_id: str,
        use_proxy: bool,
        countdown: int,
    ) -> None:
        try:
            from app.discovery.workers.discovery_tasks import run_discovery_source
            result = run_discovery_source.apply_async(
                kwargs={
                    "job_source_id": str(job_source.id),
                    "use_proxy": use_proxy,
                },
                countdown=countdown,
                queue=Q_FETCH,
            )
            logger.debug(
                "retry_dispatched: job_source=%s task_id=%s countdown=%d proxy=%s",
                job_source.id, result.id, countdown, use_proxy,
            )
        except Exception as exc:
            logger.error(
                "retry_dispatch_failed: job_source=%s error=%s", job_source.id, exc
            )

    # ── DB getters ────────────────────────────────────────────────────────────

    @staticmethod
    def _get_job(db: Session, job_id: uuid.UUID) -> DiscoveryJob:
        job = db.query(DiscoveryJob).filter(DiscoveryJob.id == job_id).first()
        if not job:
            raise ValueError(f"DiscoveryJob {job_id} not found")
        return job

    @staticmethod
    def _get_job_source(db: Session, job_source_id: uuid.UUID) -> DiscoveryJobSource:
        js = (
            db.query(DiscoveryJobSource)
            .filter(DiscoveryJobSource.id == job_source_id)
            .first()
        )
        if not js:
            raise ValueError(f"DiscoveryJobSource {job_source_id} not found")
        return js

    # ── Back-compat aliases ───────────────────────────────────────────────────

    def dispatch_job(self, db: Session, job_id: uuid.UUID) -> int:
        """Alias for start_job(). Preserved for backward compatibility."""
        return self.start_job(db, job_id)

    def handle_source_success(
        self,
        db: Session,
        job_source_id: uuid.UUID,
        candidates: list[DiscoveredCandidate],
        fetch_duration_ms: int = 0,
        parse_duration_ms: int = 0,
    ) -> None:
        """Alias for mark_source_completed(). Preserved for backward compatibility."""
        self.mark_source_completed(
            db, job_source_id, candidates, fetch_duration_ms, parse_duration_ms
        )

    def handle_source_error(
        self,
        db: Session,
        job_source_id: uuid.UUID,
        error: AdapterError,
    ) -> None:
        """Alias for mark_source_failed(). Preserved for backward compatibility."""
        self.mark_source_failed(db, job_source_id, error)
