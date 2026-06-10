"""
Dataset Ingestion Celery Tasks

Task chain for async batch import:

  start_dataset_import_job(job_id)
    → validates file, counts rows, plans chunks
    → dispatches N × process_dataset_chunk(job_id, chunk_id, start_row, num_rows)
    → dispatches finalize_dataset_import_job(job_id, countdown=...)

  process_dataset_chunk(job_id, chunk_id, start_row, num_rows)
    → reads rows [start_row, start_row+num_rows) from input file
    → creates DatasetRecord per row
    → calls DatasetImportService.process_record() for each row
    → updates job counters

  finalize_dataset_import_job(job_id)
    → checks all work done
    → computes final status (COMPLETED | PARTIAL | FAILED)
    → logs summary

Queue isolation:
  All dataset tasks run on `dataset_import` queue.
  Separate from discovery/fetch/normalize/verification queues.
  This ensures dataset batch work does not preempt live discovery.

Error handling:
  - Job-level failure → mark FAILED, stop processing
  - Chunk-level failure → bounded retry, then partial continuation
  - Record-level failure → persist FAILED status, continue chunk
  - Never retry endlessly (max_retries=3 for transient errors)

TODO Phase 2: progress events / webhook trigger after finalization
TODO Phase 2: dry-run mode (process but do not persist canonical changes)
"""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from celery import Task

from app.discovery.datasets.models import (
    DatasetImportJobStatus,
    DatasetRecord,
    DatasetRecordStatus,
)
from app.discovery.datasets.parsers import DEFAULT_CHUNK_SIZE, get_parser
from app.discovery.datasets.service import DatasetImportService
from app.core.queues import Q_DATASET_IMPORT
from app.core.task_bases import BaseDatasetImportTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)

# Time budget per chunk: if a chunk might take longer than this, reduce chunk_size
CHUNK_SOFT_TIME_LIMIT = 3600   # seconds (1 hour)
CHUNK_HARD_TIME_LIMIT = 4200   # seconds (70 min)

# Finalization countdown after last chunk dispatch (seconds)
FINALIZE_COUNTDOWN = 30


# ── start_dataset_import_job ──────────────────────────────────────────────────


@celery_app.task(
    name="dataset.start_dataset_import_job",
    base=BaseDatasetImportTask,
    bind=True,
    max_retries=2,
    default_retry_delay=60,
    queue=Q_DATASET_IMPORT,
    soft_time_limit=300,
    hard_time_limit=360,
)
def start_dataset_import_job(self: Task, job_id: str) -> dict[str, Any]:
    """
    Initialize and fan out chunk tasks for a dataset import job.

    1. Load job + source from DB
    2. Count rows + plan chunks
    3. Mark job RUNNING
    4. Dispatch process_dataset_chunk for each chunk
    5. Dispatch finalize_dataset_import_job with countdown
    """
    from app.db.session import SessionLocal

    logger.info("dataset_import_start: job=%s", job_id)

    db = SessionLocal()
    try:
        job = DatasetImportService.get_job(db, job_id)
        if not job:
            logger.error("dataset_import_start_failed: job_not_found job=%s", job_id)
            return {"status": "error", "reason": "job_not_found"}

        if job.status not in (
            DatasetImportJobStatus.PENDING.value,
            DatasetImportJobStatus.FAILED.value,  # allow restart
        ):
            logger.warning(
                "dataset_import_start_skipped: job=%s status=%s",
                job_id, job.status,
            )
            return {"status": "skipped", "reason": f"job_status={job.status}"}

        source = job.dataset_source
        source_type = source.source_type
        input_path = job.input_path

        # Parse config for chunk_size override
        config = {}
        if job.config_json:
            try:
                config = json.loads(job.config_json)
            except Exception:
                pass
        chunk_size = int(config.get("chunk_size", DEFAULT_CHUNK_SIZE))

        # ── Count rows + plan chunks ──────────────────────────────────────────
        try:
            total_rows, chunk_count = DatasetImportService.plan_chunks(
                input_path, source_type, chunk_size
            )
        except Exception as exc:
            logger.error(
                "dataset_import_start_plan_failed: job=%s error=%s",
                job_id, exc,
            )
            DatasetImportService.mark_failed(db, job_id, str(exc)[:1000])
            db.commit()
            return {"status": "failed", "reason": str(exc)}

        logger.info(
            "dataset_import_plan: job=%s total_rows=%d chunk_count=%d chunk_size=%d",
            job_id, total_rows, chunk_count, chunk_size,
        )

        # ── Mark RUNNING ──────────────────────────────────────────────────────
        DatasetImportService.mark_running(db, job_id, total_rows, chunk_count)
        db.commit()

        # ── Dispatch chunk tasks ──────────────────────────────────────────────
        for chunk_id in range(chunk_count):
            start_row = chunk_id * chunk_size
            process_dataset_chunk.apply_async(
                kwargs={
                    "job_id": job_id,
                    "chunk_id": chunk_id,
                    "start_row": start_row,
                    "num_rows": chunk_size,
                },
                queue=Q_DATASET_IMPORT,
            )

        # ── Schedule finalization ─────────────────────────────────────────────
        # Countdown provides time for chunk tasks to complete before finalization.
        # For very large imports the finalize task re-checks counters and
        # can detect if chunks are still in-flight (or it simply finalizes
        # based on whatever was processed).
        estimated_seconds = max(
            FINALIZE_COUNTDOWN,
            chunk_count * 10,  # rough: 10s per chunk minimum
        )
        finalize_dataset_import_job.apply_async(
            kwargs={"job_id": job_id},
            queue=Q_DATASET_IMPORT,
            countdown=estimated_seconds,
        )

        logger.info(
            "dataset_import_dispatched: job=%s chunks=%d finalize_in=%ds",
            job_id, chunk_count, estimated_seconds,
        )

        return {
            "status": "dispatched",
            "job_id": job_id,
            "total_rows": total_rows,
            "chunk_count": chunk_count,
        }

    except Exception as exc:
        logger.exception("dataset_import_start_error: job=%s", job_id)
        try:
            DatasetImportService.mark_failed(db, job_id, str(exc)[:1000])
            db.commit()
        except Exception:
            pass
        raise self.retry(exc=exc)
    finally:
        db.close()


# ── process_dataset_chunk ─────────────────────────────────────────────────────


@celery_app.task(
    name="dataset.process_dataset_chunk",
    base=BaseDatasetImportTask,
    bind=True,
    max_retries=3,
    default_retry_delay=30,
    queue=Q_DATASET_IMPORT,
    soft_time_limit=CHUNK_SOFT_TIME_LIMIT,
    hard_time_limit=CHUNK_HARD_TIME_LIMIT,
)
def process_dataset_chunk(
    self: Task,
    job_id: str,
    chunk_id: int,
    start_row: int,
    num_rows: int,
) -> dict[str, Any]:
    """
    Process one bounded chunk of a dataset import job.

    For each row in [start_row, start_row+num_rows):
      1. Create DatasetRecord (or detect duplicate)
      2. Read raw row from file
      3. Call DatasetImportService.process_record()
      4. Record outcome

    Atomically increments job counters after chunk completes.

    Row-level failures are isolated (job continues).
    Transient errors at chunk level trigger bounded retry.
    """
    from app.db.session import SessionLocal

    logger.info(
        "dataset_chunk_start: job=%s chunk=%d start_row=%d num_rows=%d",
        job_id, chunk_id, start_row, num_rows,
    )

    db = SessionLocal()
    try:
        job = DatasetImportService.get_job(db, job_id)
        if not job:
            logger.error("dataset_chunk_failed: job_not_found job=%s", job_id)
            return {"status": "error", "reason": "job_not_found"}

        if job.status in (
            DatasetImportJobStatus.CANCELLED.value,
            DatasetImportJobStatus.FAILED.value,
        ):
            logger.info(
                "dataset_chunk_skipped: job=%s status=%s chunk=%d",
                job_id, job.status, chunk_id,
            )
            return {"status": "skipped", "reason": f"job_status={job.status}"}

        source = job.dataset_source
        input_path = job.input_path

        # ── Parse config for chunk_size override ──────────────────────────────
        config = {}
        if job.config_json:
            try:
                config = json.loads(job.config_json)
            except Exception:
                pass
        chunk_size = int(config.get("chunk_size", DEFAULT_CHUNK_SIZE))

        # ── Read rows from file ───────────────────────────────────────────────
        try:
            parser = get_parser(source.source_type)
            raw_rows = parser.read_chunk(input_path, start_row, num_rows)
        except Exception as exc:
            logger.warning(
                "dataset_chunk_read_error: job=%s chunk=%d error=%s",
                job_id, chunk_id, exc,
            )
            raise self.retry(exc=exc)

        # ── Process rows ──────────────────────────────────────────────────────
        processed = 0
        successful = 0
        failed = 0
        skipped = 0

        for row_offset, raw_row in enumerate(raw_rows):
            absolute_row = start_row + row_offset

            # Skip malformed parse-error rows (from JSONL parser)
            if "_parse_error" in raw_row:
                skipped += 1
                processed += 1
                logger.debug(
                    "dataset_row_skipped_parse_error: job=%s row=%d",
                    job_id, absolute_row,
                )
                continue

            # ── Extract external record ID for dedup ──────────────────────────
            mapping_config_json = source.mapping_config_json
            mapping_config = None
            if mapping_config_json:
                try:
                    mapping_config = json.loads(mapping_config_json)
                except Exception:
                    pass

            adapter = DatasetImportService  # We'll use the adapter from registry
            from app.discovery.datasets.adapters import DatasetAdapterRegistry
            _adapter = DatasetAdapterRegistry.get(source.code)
            external_id = _adapter.get_record_identity(raw_row, mapping_config)

            # ── Dedup: skip if same source + external_id already merged ───────
            if external_id:
                already_merged = (
                    db.query(DatasetRecord)
                    .filter(
                        DatasetRecord.dataset_source_id == source.id,
                        DatasetRecord.external_record_id == external_id,
                        DatasetRecord.processing_status == DatasetRecordStatus.MERGED.value,
                    )
                    .first()
                )
                if already_merged:
                    logger.debug(
                        "dataset_row_dedup: job=%s row=%d external_id=%s",
                        job_id, absolute_row, external_id,
                    )
                    skipped += 1
                    processed += 1
                    continue

            # ── Create DatasetRecord ──────────────────────────────────────────
            record = DatasetRecord(
                id=str(uuid.uuid4()),
                dataset_import_job_id=job_id,
                dataset_source_id=source.id,
                external_record_id=external_id,
                raw_payload_json=json.dumps(raw_row, default=str),
                processing_status=DatasetRecordStatus.PENDING.value,
                row_number=absolute_row,
                chunk_id=chunk_id,
            )
            db.add(record)
            db.flush()

            # ── Process record ────────────────────────────────────────────────
            DatasetImportService.process_record(
                db=db,
                dataset_record=record,
                raw_row=raw_row,
                source=source,
                job=job,
            )
            db.flush()

            status_val = record.processing_status
            if status_val == DatasetRecordStatus.MERGED.value:
                successful += 1
            elif status_val == DatasetRecordStatus.SKIPPED.value:
                skipped += 1
            else:
                failed += 1

            processed += 1

        # ── Commit chunk + update counters ────────────────────────────────────
        db.commit()

        DatasetImportService.increment_counters(
            db=db,
            job_id=job_id,
            processed=processed,
            successful=successful,
            failed=failed,
            skipped=skipped,
        )
        db.commit()

        logger.info(
            "dataset_chunk_done: job=%s chunk=%d "
            "processed=%d successful=%d failed=%d skipped=%d",
            job_id, chunk_id, processed, successful, failed, skipped,
        )

        return {
            "status": "completed",
            "job_id": job_id,
            "chunk_id": chunk_id,
            "processed": processed,
            "successful": successful,
            "failed": failed,
            "skipped": skipped,
        }

    except Exception as exc:
        logger.exception(
            "dataset_chunk_error: job=%s chunk=%d",
            job_id, chunk_id,
        )
        try:
            db.rollback()
        except Exception:
            pass
        raise self.retry(exc=exc)
    finally:
        db.close()


# ── finalize_dataset_import_job ───────────────────────────────────────────────


@celery_app.task(
    name="dataset.finalize_dataset_import_job",
    base=BaseDatasetImportTask,
    bind=True,
    max_retries=2,
    default_retry_delay=60,
    queue=Q_DATASET_IMPORT,
    soft_time_limit=120,
    hard_time_limit=180,
)
def finalize_dataset_import_job(self: Task, job_id: str) -> dict[str, Any]:
    """
    Compute and persist the final status for a dataset import job.

    Checks current counters (set by chunk tasks) and determines:
      COMPLETED — all records successful
      PARTIAL   — some failures but significant success
      FAILED    — all failed or fatal

    This task runs after a countdown to allow chunks to finish.
    For very large imports, operators may re-dispatch this manually.
    """
    from app.db.session import SessionLocal

    logger.info("dataset_import_finalize: job=%s", job_id)

    db = SessionLocal()
    try:
        job = DatasetImportService.get_job(db, job_id)
        if not job:
            logger.error("dataset_finalize_failed: job_not_found job=%s", job_id)
            return {"status": "error", "reason": "job_not_found"}

        # If already terminal, skip
        if job.status in (
            DatasetImportJobStatus.COMPLETED.value,
            DatasetImportJobStatus.FAILED.value,
            DatasetImportJobStatus.PARTIAL.value,
            DatasetImportJobStatus.CANCELLED.value,
        ):
            logger.info(
                "dataset_finalize_skipped: job=%s already_status=%s",
                job_id, job.status,
            )
            return {"status": "skipped", "reason": f"already={job.status}"}

        final_status = DatasetImportService.finalize(db, job_id)
        db.commit()

        logger.info(
            "dataset_import_finalized: job=%s final_status=%s",
            job_id, final_status,
        )

        # TODO Phase 2: trigger read model refresh / scoring pipeline hook here

        return {
            "status": "finalized",
            "job_id": job_id,
            "final_status": final_status,
        }

    except Exception as exc:
        logger.exception("dataset_finalize_error: job=%s", job_id)
        try:
            db.rollback()
        except Exception:
            pass
        raise self.retry(exc=exc)
    finally:
        db.close()
