"""
Enrichment Tasks — data enrichment + scoring.

Queue: analysis_q
  - Enrichment combines external data fetching + scoring
  - Shares analysis queue since it can involve AI/external calls
  - Isolated from discovery/fetch/normalize/verification queues

Retry policy (BaseAnalysisTask):
  - max_retries=2, delay=30s
  - ValueError (missing website, company not found) → terminal, no retry
  - External enrichment failures → bounded retry
"""
import logging

from app.core.queues import Q_ANALYSIS
from app.core.task_bases import BaseAnalysisTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(
    name="enrichment_job",
    base=BaseAnalysisTask,
    bind=True,
    queue=Q_ANALYSIS,
    max_retries=2,
    default_retry_delay=30,
    time_limit=300,
    soft_time_limit=270,
)
def enrichment_job(self: BaseAnalysisTask, company_id: int) -> None:
    from app.db.session import SessionLocal
    from app.models.contact import Contact
    from app.models.raw_page import RawPage
    from app.models.signal import Signal
    from app.services.enrichment_service import run_enrichment
    from app.services.scoring_service import calculate_score

    self.log_start(f"company={company_id}")
    db = SessionLocal()
    try:
        # Idempotency guard: avoid re-crawling companies already enriched.
        existing_contacts = (
            db.query(Contact.id)
            .filter(Contact.company_id == company_id)
            .limit(1)
            .first()
            is not None
        )
        existing_signals = (
            db.query(Signal.id)
            .filter(Signal.company_id == company_id)
            .limit(1)
            .first()
            is not None
        )
        existing_pages = (
            db.query(RawPage.id)
            .filter(RawPage.company_id == company_id)
            .limit(1)
            .first()
            is not None
        )
        if existing_pages and (existing_contacts or existing_signals):
            logger.info(
                "enrichment_job_skipped: company=%d already_enriched contacts=%s signals=%s",
                company_id,
                existing_contacts,
                existing_signals,
            )
            return

        run_enrichment(db, company_id)
        calculate_score(db, company_id)
        self.log_done(f"company={company_id}")
    except ValueError as exc:
        # Non-retryable: missing website or company not found
        logger.warning(
            "enrichment_job_skipped: company=%d reason=%s", company_id, exc
        )
        # Terminal — do not retry
    except Exception as exc:
        logger.exception("enrichment_job_failed: company=%d", company_id)
        db.rollback()
        self.log_retry(exc, self.default_retry_delay)
        raise self.retry(exc=exc, countdown=self.default_retry_delay)
    finally:
        db.close()
