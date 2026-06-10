"""
Export Tasks — file generation and delivery.

Queue: export_q
  - Isolated from online-sensitive and discovery queues
  - File generation / storage writes can be slow; workers tune for that
  - Concurrency: 2-4 workers (I/O + CPU mix)

Retry policy (BaseExportTask):
  - max_retries=2, delay=20s
  - Storage / file write failures may be transient → bounded retry
  - Fatal generation errors (bad data, missing company) → terminal
"""
import logging

from app.core.queues import Q_EXPORT
from app.core.task_bases import BaseExportTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(
    name="export_job",
    base=BaseExportTask,
    bind=True,
    queue=Q_EXPORT,
    max_retries=2,
    default_retry_delay=20,
    time_limit=300,
    soft_time_limit=270,
)
def export_job(
    self: BaseExportTask,
    export_id: int,
    user_id: int,
    fmt: str,
    list_id: int | None = None,
    company_ids: list[int] | None = None,
) -> None:
    from app.db.session import SessionLocal
    from app.schemas.export import ExportStatus
    from app.services.export_service import run_export, update_export_status

    self.log_start(f"export={export_id} fmt={fmt}")
    db = SessionLocal()
    try:
        update_export_status(db, export_id, ExportStatus.running)
        file_path = run_export(db, export_id, fmt, list_id, company_ids)
        update_export_status(db, export_id, ExportStatus.completed, file_path)
        self.log_done(f"export={export_id} path={file_path}")
    except Exception as exc:
        logger.exception("export_job_failed: export=%d", export_id)
        db.rollback()
        update_export_status(db, export_id, ExportStatus.failed)
        self.log_retry(exc, self.default_retry_delay)
        raise self.retry(exc=exc, countdown=self.default_retry_delay)
    finally:
        db.close()
