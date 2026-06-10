"""
Merge Layer — Celery Tasks

Task topology for the parse → normalize → merge pipeline:

  normalize_and_merge_parsed_company(parsed_company_id)
    → load ParsedCompany with contacts/socials
    → NormalizationService.normalize_parsed_company()
    → CanonicalMatchService.find_match()
    → CanonicalMergeService.merge_or_create()
    → update DiscoveryJobResult.company_id
    → update counters on DiscoveryJobSource / DiscoveryJob

Queue: normalize (DB-bound, concurrent-safe)

Idempotency:
  - ParsedCompany.merge_status != PENDING → skip
  - CanonicalMergeService is idempotent for same input
  - DiscoveryJobResult.company_id update is safe to repeat

Observability:
  All meaningful events are logged at INFO or WARNING level.
  TODO Phase 2: add metrics for normalization latency, match rates, dedup counts
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from celery import Task

from app.core.queues import Q_NORMALIZE, Q_PARSE, Q_VERIFICATION
from app.core.task_bases import BaseNormalizeTask, BaseParseTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(
    name="merge.normalize_and_merge_parsed_company",
    base=BaseNormalizeTask,
    bind=True,
    acks_late=True,
    max_retries=2,
    default_retry_delay=15,
    queue=Q_NORMALIZE,
    time_limit=120,
    soft_time_limit=100,
)
def normalize_and_merge_parsed_company(
    self: Task,
    parsed_company_id: str,
    discovery_job_id: str | None = None,
    discovery_job_source_id: str | None = None,
) -> dict[str, Any]:
    """
    Full normalization + canonical merge pipeline for one ParsedCompany.

    Steps:
      1. Load ParsedCompany (with contacts + socials)
      2. Skip if already processed (merge_status != PENDING)
      3. NormalizationService.normalize_parsed_company()
      4. CanonicalMatchService.find_match()
      5. CanonicalMergeService.merge_or_create()
      6. Update DiscoveryJobResult.company_id + normalization_status
      7. Update DiscoveryJobSource.normalized_result_count
      8. Update DiscoveryJob.normalized_count
    """
    from app.db.session import SessionLocal
    from app.discovery.merge.matcher import CanonicalMatchService
    from app.discovery.merge.merger import CanonicalMergeService
    from app.discovery.models.job import DiscoveryJob
    from app.discovery.models.job_result import DiscoveryJobResult, NormalizationStatus
    from app.discovery.models.job_source import DiscoveryJobSource
    from app.discovery.normalize.service import NormalizationService
    from app.discovery.parse.models import MergeStatus, ParsedCompany
    from sqlalchemy import update as sa_update
    from sqlalchemy.orm import joinedload

    db = SessionLocal()

    try:
        # ── 1. Load ParsedCompany ─────────────────────────────────────────────
        parsed = (
            db.query(ParsedCompany)
            .options(
                joinedload(ParsedCompany.contacts),
                joinedload(ParsedCompany.socials),
            )
            .filter(ParsedCompany.id == parsed_company_id)
            .first()
        )

        if not parsed:
            logger.error(
                "normalize_and_merge: parsed_company=%s not found",
                parsed_company_id,
            )
            return {"status": "error", "reason": "not_found"}

        # ── 2. Idempotency guard ──────────────────────────────────────────────
        if parsed.merge_status != MergeStatus.PENDING.value:
            logger.info(
                "normalize_and_merge: parsed=%s already processed (status=%s), skipping",
                parsed_company_id, parsed.merge_status,
            )
            return {"status": "skipped", "reason": "already_processed"}

        logger.info(
            "normalize_merge_started: parsed=%s source=%s name=%s",
            parsed_company_id, parsed.source_id, parsed.raw_name or "(none)",
        )

        # Resolve job context (prefer task args, fall back to model fields)
        job_id = discovery_job_id or parsed.discovery_job_id
        js_id = discovery_job_source_id or parsed.discovery_job_source_id

        # ── 3. Normalize ──────────────────────────────────────────────────────
        NormalizationService.normalize_parsed_company(None, parsed)
        db.flush()

        logger.debug(
            "normalization_done: parsed=%s norm_domain=%s norm_name=%s",
            parsed_company_id,
            parsed.norm_domain or "(none)",
            parsed.norm_name or "(none)",
        )

        # ── 4. Match ──────────────────────────────────────────────────────────
        match = CanonicalMatchService.find_match(db, parsed)

        logger.info(
            "canonical_match: parsed=%s type=%s company_id=%s confidence=%.2f",
            parsed_company_id, match.match_type.value,
            match.company_id or "none", match.confidence,
        )

        # ── 5. Merge / create ─────────────────────────────────────────────────
        company = CanonicalMergeService.merge_or_create(
            db=db,
            parsed=parsed,
            match=match,
            discovery_job_id=job_id,
            discovery_job_source_id=js_id,
        )

        db.flush()

        # ── 6. Update DiscoveryJobResult ──────────────────────────────────────
        updated_results = _link_job_result(
            db=db,
            parsed_company_id=parsed_company_id,
            parsed_external_id=parsed.external_id,
            js_id=js_id,
            company_id=company.id,
        )

        # ── 7. Update DiscoveryJobSource counter ──────────────────────────────
        if js_id and updated_results > 0:
            db.execute(
                sa_update(DiscoveryJobSource)
                .where(DiscoveryJobSource.id == uuid.UUID(js_id))
                .values(
                    normalized_result_count=(
                        DiscoveryJobSource.normalized_result_count + updated_results
                    )
                )
            )

        # ── 8. Update DiscoveryJob counter ────────────────────────────────────
        if job_id and updated_results > 0:
            db.execute(
                sa_update(DiscoveryJob)
                .where(DiscoveryJob.id == uuid.UUID(job_id))
                .values(
                    normalized_count=DiscoveryJob.normalized_count + updated_results
                )
            )

        db.commit()

        logger.info(
            "normalize_merge_done: parsed=%s company=%d merge_status=%s results_linked=%d",
            parsed_company_id, company.id, parsed.merge_status, updated_results,
        )

        # ── Dispatch verification tasks (fire-and-forget) ─────────────────────
        _dispatch_verification(parsed_company_id=parsed_company_id, company_id=company.id)

        # ── Dispatch read model refresh (fire-and-forget) ─────────────────────
        _dispatch_read_model_refresh(company_id=company.id)
        # ── Dispatch website enrichment (fire-and-forget) ─────────────────────
        _dispatch_enrichment(company_id=company.id)

        return {
            "status": "success",
            "parsed_company_id": parsed_company_id,
            "company_id": company.id,
            "merge_status": parsed.merge_status,
            "results_linked": updated_results,
        }

    except Exception as exc:
        db.rollback()
        logger.exception(
            "normalize_and_merge error: parsed=%s error=%s",
            parsed_company_id, exc,
        )
        try:
            raise self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            # Mark ParsedCompany as FAILED so it's not re-queued on next run
            try:
                from app.discovery.parse.models import ParsedCompany, MergeStatus
                db2 = SessionLocal()
                db2.execute(
                    sa_update(ParsedCompany)
                    .where(ParsedCompany.id == parsed_company_id)
                    .values(merge_status=MergeStatus.FAILED.value)
                )
                db2.commit()
                db2.close()
            except Exception:
                pass
            return {"status": "failed", "reason": str(exc)}

    finally:
        db.close()


# ── Helpers ───────────────────────────────────────────────────────────────────


def _link_job_result(
    db: Any,
    parsed_company_id: str,
    parsed_external_id: str | None,
    js_id: str | None,
    company_id: int,
) -> int:
    """
    Link DiscoveryJobResult row(s) to the resolved canonical company.

    Attempts to find the result via parsed_company_id FK first.
    Falls back to source_record_id match if FK is not populated.

    Returns number of rows updated.
    """
    from app.discovery.models.job_result import DiscoveryJobResult, NormalizationStatus

    updated = 0

    # Primary: find result by parsed_company_id FK
    rows = (
        db.query(DiscoveryJobResult)
        .filter(DiscoveryJobResult.parsed_company_id == parsed_company_id)
        .all()
    )

    # Fallback: match by source_record_id if no FK was set (backward compat)
    if not rows and parsed_external_id and js_id:
        rows = (
            db.query(DiscoveryJobResult)
            .filter(
                DiscoveryJobResult.job_source_id == uuid.UUID(js_id),
                DiscoveryJobResult.source_record_id == parsed_external_id,
                DiscoveryJobResult.company_id.is_(None),
            )
            .all()
        )

    for row in rows:
        if row.company_id == company_id and row.normalization_status == NormalizationStatus.NORMALIZED.value:
            continue  # already linked — no-op
        row.company_id = company_id
        row.normalization_status = NormalizationStatus.NORMALIZED.value
        updated += 1

    if not rows:
        logger.debug(
            "link_job_result_not_found: parsed=%s external=%s js=%s — "
            "result may not have been created yet",
            parsed_company_id, parsed_external_id or "(none)", js_id or "(none)",
        )

    return updated


@celery_app.task(
    name="merge.persist_parsed_candidates",
    base=BaseParseTask,
    bind=True,
    acks_late=True,
    max_retries=1,
    default_retry_delay=10,
    queue=Q_PARSE,
    time_limit=120,
    soft_time_limit=100,
)
def persist_parsed_candidates_task(
    self: Task,
    candidate_dicts: list[dict[str, Any]],
    source_id: str,
    discovery_job_id: str | None = None,
    discovery_job_source_id: str | None = None,
    raw_artifact_id: str | None = None,
) -> dict[str, Any]:
    """
    Phase 2 async path: persist a list of candidate dicts as ParsedCompany rows,
    then fan out normalize_and_merge_parsed_company per row.

    candidate_dicts: list of DiscoveredCandidate.to_dict() outputs.
    Called by process_fetch_artifact after parsing a stored artifact.
    """
    from app.db.session import SessionLocal
    from app.discovery.adapters.base import DiscoveredCandidate
    from app.discovery.parse.service import ParsePersistenceService

    db = SessionLocal()
    try:
        candidates = [
            DiscoveredCandidate(**{
                k: v for k, v in d.items()
                if k in DiscoveredCandidate.__dataclass_fields__
            })
            for d in candidate_dicts
        ]

        parsed_companies = ParsePersistenceService.persist_candidates(
            db=db,
            candidates=candidates,
            source_id=source_id,
            discovery_job_id=discovery_job_id,
            discovery_job_source_id=discovery_job_source_id,
            raw_artifact_id=raw_artifact_id,
        )
        db.commit()

        # Fan out normalization per parsed company
        for pc in parsed_companies:
            normalize_and_merge_parsed_company.apply_async(
                kwargs={
                    "parsed_company_id": str(pc.id),
                    "discovery_job_id": discovery_job_id,
                    "discovery_job_source_id": discovery_job_source_id,
                },
                queue=Q_NORMALIZE,
            )

        return {
            "status": "success",
            "persisted": len(parsed_companies),
            "dispatched_normalize": len(parsed_companies),
        }

    except Exception as exc:
        db.rollback()
        logger.exception(
            "persist_parsed_candidates error: source=%s error=%s", source_id, exc
        )
        try:
            raise self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "failed", "reason": str(exc)}
    finally:
        db.close()


# ── Internal helpers ──────────────────────────────────────────────────────────


def _dispatch_read_model_refresh(company_id: int) -> None:
    """
    Fire-and-forget: enqueue read model refresh for a company after merge.
    Isolated so that any error here never affects the merge task result.
    """
    try:
        from app.read_models.tasks import dispatch_read_model_refresh
        dispatch_read_model_refresh(company_id)
        logger.debug(
            "read_model_refresh_queued_from_merge: company=%d", company_id
        )
    except Exception as exc:
        logger.error(
            "read_model_refresh_dispatch_failed: company=%d error=%s",
            company_id, exc,
        )


def _dispatch_verification(parsed_company_id: str, company_id: int) -> None:
    """
    Fire-and-forget: enqueue dispatch_verification_for_parsed_company.
    Isolated so that any error here never affects the merge task result.

    TODO Phase 2: batch dispatches to reduce task fan-out for large crawls.
    """
    try:
        from app.discovery.verification.tasks import (
            dispatch_verification_for_parsed_company,
        )
        dispatch_verification_for_parsed_company.apply_async(
            kwargs={
                "parsed_company_id": parsed_company_id,
                "company_id": company_id,
            },
            queue=Q_VERIFICATION,
        )
        logger.debug(
            "verification_dispatch_queued: parsed=%s company=%d",
            parsed_company_id, company_id,
        )
    except Exception as exc:
        logger.error(
            "verification_dispatch_failed: parsed=%s company=%d error=%s",
            parsed_company_id, company_id, exc,
        )


def _dispatch_enrichment(company_id: int) -> None:
    """
    Fire-and-forget: enqueue enrichment for website-bearing canonical company.
    Enrichment job itself guards for missing website and safely no-ops.
    """
    try:
        from app.workers.enrichment_tasks import enrichment_job

        enrichment_job.apply_async(kwargs={"company_id": company_id})
        logger.debug("enrichment_dispatch_queued: company=%d", company_id)
    except Exception as exc:
        logger.error(
            "enrichment_dispatch_failed: company=%d error=%s",
            company_id,
            exc,
        )
