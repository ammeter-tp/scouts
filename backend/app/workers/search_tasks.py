"""
Legacy Search Tasks — pre-discovery-v2 search path.

Queue: discovery_q
  - Routes through discovery orchestration queue
  - Legacy path; new discovery uses POST /search/discovery instead

Retry policy (BaseDiscoveryTask):
  - max_retries=3, delay=15s exponential
  - Search provider transient failures → bounded retry
  - status="failed" persisted on exhaustion
"""
import logging

from app.core.queues import Q_DISCOVERY
from app.core.task_bases import BaseDiscoveryTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(
    name="search_job",
    base=BaseDiscoveryTask,
    bind=True,
    queue=Q_DISCOVERY,
    max_retries=3,
    default_retry_delay=15,
    time_limit=120,
    soft_time_limit=100,
)
def search_job(self: BaseDiscoveryTask, search_id: str, params: dict) -> None:
    from app.db.session import SessionLocal
    from app.services.search_provider import search_companies
    from app.services.search_service import save_companies, set_status, store_company_ids

    self.log_start(f"search={search_id}")
    set_status(search_id, "running")
    db = SessionLocal()

    try:
        raw_companies = search_companies(
            query=params.get("query", ""),
            industry=params.get("industry"),
            country=params.get("country"),
            city=params.get("city"),
            company_size=params.get("company_size"),
        )

        company_ids = save_companies(db, raw_companies)
        store_company_ids(search_id, company_ids)
        set_status(search_id, "completed")

        self.log_done(f"search={search_id} companies={len(company_ids)}")

    except Exception as exc:
        logger.exception("search_job_failed: search=%s", search_id)
        set_status(search_id, "failed")
        self.log_retry(exc, self.default_retry_delay)
        raise self.retry(exc=exc, countdown=self.default_retry_delay)

    finally:
        db.close()
