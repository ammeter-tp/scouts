"""
Read Model Celery Tasks

Task topology:
  refresh_company_read_model(company_id)
    → CompanyReadModelProjector.project_one()
    → called after every write-side change (merge, verification, scoring)

  refresh_company_read_model_batch(company_ids)
    → batch wrapper for multiple companies in one task
    → used when a bulk operation affects many companies

  rebuild_company_read_models()
    → full table rebuild: iterate all Company.id + dispatch per-company tasks
    → safe to rerun (idempotent projection)
    → used for backfill / schema migrations

  rebuild_company_read_model_batch(company_ids)
    → same as per-company refresh but via direct DB access (no fan-out)
    → used by rebuild_company_read_models for each chunk

Queue: read_model_queue
  - Isolated from discovery/fetch/verification queues
  - Workers can be separate process pool tuned for DB-bound work
  - Low priority relative to discovery (batch rebuilds can be slow)

Retry policy:
  - refresh_company_read_model: max 3 retries for transient DB errors
  - rebuild tasks: max 2 retries, longer delay

Observability:
  - All events logged at INFO
  - TODO Phase 2: emit projection latency metrics

TODO Phase 2: add dirty-flag support so rebuild skips unchanged companies
TODO Phase 2: fan-out rebuild in parallel using chord/group
"""
from __future__ import annotations

import logging
import math
from typing import Any

from celery import Task

from app.core.queues import Q_MAINTENANCE, Q_READ_MODEL
from app.core.task_bases import BaseMaintenanceTask, BaseReadModelTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)

# Chunk size for full rebuild fan-out
REBUILD_CHUNK_SIZE = 200


# ── refresh_company_read_model ────────────────────────────────────────────────


@celery_app.task(
    name="read_model.refresh_company_read_model",
    base=BaseReadModelTask,
    bind=True,
    acks_late=True,
    max_retries=3,
    default_retry_delay=10,
    queue=Q_READ_MODEL,
    time_limit=60,
    soft_time_limit=50,
)
def refresh_company_read_model(
    self: Task,
    company_id: int,
) -> dict[str, Any]:
    """
    Refresh read model row for one company.
    Called automatically after write-side changes.
    """
    from app.db.session import SessionLocal
    from app.read_models.projector import CompanyReadModelProjector

    db = SessionLocal()
    try:
        row = CompanyReadModelProjector.project_one(db, company_id)
        db.commit()

        if row:
            return {
                "status": "ok",
                "company_id": company_id,
                "display_name": row.display_name,
                "score": row.score,
            }
        return {"status": "skipped", "reason": "company_not_found", "company_id": company_id}

    except Exception as exc:
        db.rollback()
        logger.exception(
            "read_model_refresh_error: company=%d", company_id
        )
        raise self.retry(exc=exc)
    finally:
        db.close()


# ── refresh_company_read_model_batch ─────────────────────────────────────────


@celery_app.task(
    name="read_model.refresh_company_read_model_batch",
    base=BaseReadModelTask,
    bind=True,
    acks_late=True,
    max_retries=2,
    default_retry_delay=15,
    queue=Q_READ_MODEL,
    time_limit=300,
    soft_time_limit=270,
)
def refresh_company_read_model_batch(
    self: Task,
    company_ids: list[int],
) -> dict[str, Any]:
    """
    Refresh read model for a list of company IDs in one task.
    More efficient than N individual tasks when a bulk operation affects many companies.
    """
    from app.db.session import SessionLocal
    from app.read_models.projector import CompanyReadModelProjector

    db = SessionLocal()
    results = {"ok": 0, "skipped": 0, "failed": 0}
    try:
        for company_id in company_ids:
            try:
                row = CompanyReadModelProjector.project_one(db, company_id)
                if row:
                    results["ok"] += 1
                else:
                    results["skipped"] += 1
            except Exception as exc:
                logger.warning(
                    "read_model_batch_item_fail: company=%d error=%s",
                    company_id, exc,
                )
                results["failed"] += 1

        db.commit()

        logger.info(
            "read_model_batch_done: total=%d ok=%d skipped=%d failed=%d",
            len(company_ids), results["ok"], results["skipped"], results["failed"],
        )
        return {"status": "ok", "count": len(company_ids), **results}

    except Exception as exc:
        db.rollback()
        logger.exception("read_model_batch_error: count=%d", len(company_ids))
        raise self.retry(exc=exc)
    finally:
        db.close()


# ── rebuild_company_read_models ───────────────────────────────────────────────


@celery_app.task(
    name="read_model.rebuild_company_read_models",
    base=BaseMaintenanceTask,
    bind=True,
    max_retries=2,
    default_retry_delay=60,
    queue=Q_MAINTENANCE,
    time_limit=3600,
    soft_time_limit=3540,
)
def rebuild_company_read_models(
    self: Task,
    chunk_size: int = REBUILD_CHUNK_SIZE,
) -> dict[str, Any]:
    """
    Full rebuild of company_read_models for all companies.

    Iterates all Company.id values in chunks and dispatches
    rebuild_company_read_model_batch per chunk.

    Safe to rerun: projection upserts are idempotent.
    """
    from app.db.session import SessionLocal
    from app.models.company import Company

    db = SessionLocal()
    try:
        company_ids = [row.id for row in db.query(Company.id).all()]
        total = len(company_ids)
        chunk_count = max(1, math.ceil(total / chunk_size))

        logger.info(
            "read_model_rebuild_started: total_companies=%d chunk_size=%d chunk_count=%d",
            total, chunk_size, chunk_count,
        )

        for i in range(chunk_count):
            batch = company_ids[i * chunk_size: (i + 1) * chunk_size]
            rebuild_company_read_model_batch.apply_async(
                kwargs={"company_ids": batch},
                queue=Q_READ_MODEL,
            )

        logger.info(
            "read_model_rebuild_dispatched: total=%d chunks=%d",
            total, chunk_count,
        )
        return {
            "status": "dispatched",
            "total_companies": total,
            "chunk_count": chunk_count,
            "chunk_size": chunk_size,
        }

    except Exception as exc:
        logger.exception("read_model_rebuild_error")
        raise self.retry(exc=exc)
    finally:
        db.close()


# ── Internal dispatch helper ──────────────────────────────────────────────────


def dispatch_read_model_refresh(company_id: int) -> None:
    """
    Fire-and-forget read model refresh dispatch.
    Called from write-side hooks (merge, verification, scoring, dataset ingestion).
    Never raises — isolated from main pipeline.

    TODO Phase 2: debounce rapid successive refreshes for same company_id
    """
    try:
        refresh_company_read_model.apply_async(
            kwargs={"company_id": company_id},
            queue=Q_READ_MODEL,
        )
        logger.debug(
            "read_model_refresh_queued: company=%d", company_id
        )
    except Exception as exc:
        logger.error(
            "read_model_refresh_dispatch_failed: company=%d error=%s",
            company_id, exc,
        )
