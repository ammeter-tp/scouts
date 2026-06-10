"""
Analysis Tasks — AI / LLM-backed company analysis.

Queue: analysis_q
  - Isolated from all lighter workloads
  - Prevents LLM instability from poisoning discovery/fetch/normalize
  - Workers may be GPU-backed; concurrency should be low (1-4)

Retry policy (BaseAnalysisTask):
  - max_retries=2, delay=30s
  - LLM instability is common; bounded retries prevent poisoning analysis backlog
  - ValueError (missing website, company not found) → terminal, no retry
"""
import logging

from app.core.queues import Q_ANALYSIS
from app.core.task_bases import BaseAnalysisTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(
    name="analysis_job",
    base=BaseAnalysisTask,
    bind=True,
    queue=Q_ANALYSIS,
    max_retries=2,
    default_retry_delay=30,
    time_limit=300,
    soft_time_limit=270,
)
def analysis_job(self: BaseAnalysisTask, company_id: int) -> None:
    from app.db.session import SessionLocal
    from app.services.analysis_service import run_analysis, set_status

    self.log_start(f"company={company_id}")
    db = SessionLocal()
    try:
        run_analysis(db, company_id)
        self.log_done(f"company={company_id}")
    except ValueError as exc:
        # Non-retryable: missing website, company not found, etc.
        logger.warning(
            "analysis_job_skipped: company=%d reason=%s", company_id, exc
        )
        set_status(company_id, "failed", str(exc))
        # Terminal — do not retry
    except Exception as exc:
        logger.exception("analysis_job_failed: company=%d", company_id)
        db.rollback()
        set_status(company_id, "failed", str(exc))
        self.log_retry(exc, self.default_retry_delay)
        raise self.retry(exc=exc, countdown=self.default_retry_delay)
    finally:
        db.close()
