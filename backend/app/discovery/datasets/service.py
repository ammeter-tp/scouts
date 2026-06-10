"""
Dataset Import Service

Manages the dataset import job lifecycle:
  - create_import_job(): create DatasetImportJob + validate source + file
  - get_job(): status/progress lookup
  - list_jobs(): paginated job listing
  - update_job_counters(): atomic counter increments
  - finalize_job(): set terminal status based on counters

Row-level processing pipeline (called by chunk tasks):
  - process_record(): parse → normalize → match → merge → provenance → verification

Reuse policy:
  - Normalization: NormalizationService (same as discovery pipeline)
  - Matching: CanonicalMatchService (same)
  - Merging: CanonicalMergeService (same) — provenance links to dataset source
  - Verification: dispatch_verification_for_parsed_company (same trigger)

Idempotency safeguards:
  - External record ID + source dedup (skip if same source_id + external_id already merged)
  - Within-job normalized_key dedup (skip if same key already processed in this job)
  - ParsedCompany.external_id + job_source dedup (from parse layer)

Architecture boundary:
  - Does NOT use FetchRequest, CrawlRun, RawArtifact
  - Does NOT use anti-ban / rate limiting / cooldown
  - DOES create ParsedCompany rows (reusing parse layer model)
  - DOES call CanonicalMergeService, NormalizationService (full reuse)
"""
from __future__ import annotations

import json
import logging
import math
import os
import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import update as sa_update
from sqlalchemy.orm import Session

from app.core.queues import Q_VERIFICATION
from app.discovery.datasets.adapters import DatasetAdapterRegistry
from app.discovery.datasets.models import (
    DatasetImportJob,
    DatasetImportJobStatus,
    DatasetRecord,
    DatasetRecordStatus,
    DatasetSource,
    DatasetSourceType,
)
from app.discovery.datasets.parsers import DEFAULT_CHUNK_SIZE, detect_format, get_parser

logger = logging.getLogger(__name__)

# Threshold: if < MIN_SUCCESS_RATIO succeed, job becomes FAILED instead of PARTIAL
MIN_SUCCESS_RATIO = 0.10


# ── DatasetImportService ──────────────────────────────────────────────────────


class DatasetImportService:
    """
    Lifecycle management for dataset import jobs.
    All methods are classmethods — inject Session per call.
    """

    # ── Job management ────────────────────────────────────────────────────────

    @classmethod
    def create_import_job(
        cls,
        db: Session,
        source_code: str,
        input_path: str,
        config: dict[str, Any] | None = None,
    ) -> DatasetImportJob:
        """
        Create a DatasetImportJob and validate preconditions.

        Raises:
          ValueError: if source_code is unknown, disabled, or file not found
        """
        source = cls.get_source(db, source_code)
        if not source:
            raise ValueError(f"Dataset source '{source_code}' not found")
        if not source.enabled:
            raise ValueError(f"Dataset source '{source_code}' is disabled")

        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")

        # Detect source_type from file extension if not set on source
        source_type = source.source_type
        if source_type == DatasetSourceType.OTHER.value:
            detected = detect_format(input_path)
            if detected != "other":
                source_type = detected

        file_name = os.path.basename(input_path)

        job = DatasetImportJob(
            id=str(uuid.uuid4()),
            dataset_source_id=source.id,
            status=DatasetImportJobStatus.PENDING.value,
            input_path=input_path,
            file_name=file_name,
            config_json=json.dumps(config) if config else None,
        )
        db.add(job)
        db.flush()

        logger.info(
            "dataset_import_job_created: job=%s source=%s file=%s",
            job.id, source_code, file_name,
        )
        return job

    @classmethod
    def get_job(cls, db: Session, job_id: str) -> DatasetImportJob | None:
        return db.query(DatasetImportJob).filter(DatasetImportJob.id == job_id).first()

    @classmethod
    def list_jobs(
        cls,
        db: Session,
        source_code: str | None = None,
        status: str | None = None,
        page: int = 1,
        limit: int = 20,
    ) -> list[DatasetImportJob]:
        q = db.query(DatasetImportJob)
        if source_code:
            source = cls.get_source(db, source_code)
            if source:
                q = q.filter(DatasetImportJob.dataset_source_id == source.id)
        if status:
            q = q.filter(DatasetImportJob.status == status)
        return (
            q.order_by(DatasetImportJob.created_at.desc())
            .offset((page - 1) * limit)
            .limit(limit)
            .all()
        )

    @classmethod
    def get_source(cls, db: Session, code: str) -> DatasetSource | None:
        return db.query(DatasetSource).filter(DatasetSource.code == code).first()

    @classmethod
    def get_or_create_source(
        cls,
        db: Session,
        code: str,
        name: str,
        source_type: str = DatasetSourceType.CSV.value,
        mapping_config: dict | None = None,
    ) -> DatasetSource:
        """Upsert a DatasetSource by code."""
        existing = cls.get_source(db, code)
        if existing:
            return existing
        source = DatasetSource(
            code=code,
            name=name,
            source_type=source_type,
            mapping_config_json=json.dumps(mapping_config) if mapping_config else None,
        )
        db.add(source)
        db.flush()
        return source

    # ── Job lifecycle transitions ─────────────────────────────────────────────

    @classmethod
    def mark_running(
        cls, db: Session, job_id: str, total_records: int, chunk_count: int
    ) -> None:
        now = datetime.now(timezone.utc)
        db.execute(
            sa_update(DatasetImportJob)
            .where(DatasetImportJob.id == job_id)
            .values(
                status=DatasetImportJobStatus.RUNNING.value,
                started_at=now,
                total_records=total_records,
                chunk_count=chunk_count,
                updated_at=now,
            )
        )
        db.flush()

    @classmethod
    def increment_counters(
        cls,
        db: Session,
        job_id: str,
        processed: int = 0,
        successful: int = 0,
        failed: int = 0,
        skipped: int = 0,
    ) -> None:
        now = datetime.now(timezone.utc)
        db.execute(
            sa_update(DatasetImportJob)
            .where(DatasetImportJob.id == job_id)
            .values(
                processed_records=DatasetImportJob.processed_records + processed,
                successful_records=DatasetImportJob.successful_records + successful,
                failed_records=DatasetImportJob.failed_records + failed,
                skipped_records=DatasetImportJob.skipped_records + skipped,
                updated_at=now,
            )
        )
        db.flush()

    @classmethod
    def finalize(cls, db: Session, job_id: str) -> str:
        """
        Compute final job status from counters.
        Returns the final status value.
        """
        job = cls.get_job(db, job_id)
        if not job:
            return DatasetImportJobStatus.FAILED.value

        total = job.total_records or job.processed_records or 0
        successful = job.successful_records
        failed = job.failed_records

        if total == 0:
            final_status = DatasetImportJobStatus.FAILED.value
        elif failed == 0:
            final_status = DatasetImportJobStatus.COMPLETED.value
        elif successful == 0:
            final_status = DatasetImportJobStatus.FAILED.value
        elif successful / max(total, 1) < MIN_SUCCESS_RATIO:
            final_status = DatasetImportJobStatus.FAILED.value
        else:
            final_status = DatasetImportJobStatus.PARTIAL.value

        now = datetime.now(timezone.utc)
        db.execute(
            sa_update(DatasetImportJob)
            .where(DatasetImportJob.id == job_id)
            .values(
                status=final_status,
                finished_at=now,
                updated_at=now,
            )
        )
        db.flush()

        logger.info(
            "dataset_import_finalized: job=%s status=%s "
            "total=%d successful=%d failed=%d skipped=%d",
            job_id, final_status, total, successful, failed, job.skipped_records,
        )
        return final_status

    @classmethod
    def mark_failed(cls, db: Session, job_id: str, error_message: str) -> None:
        now = datetime.now(timezone.utc)
        db.execute(
            sa_update(DatasetImportJob)
            .where(DatasetImportJob.id == job_id)
            .values(
                status=DatasetImportJobStatus.FAILED.value,
                error_message=error_message[:2000],
                finished_at=now,
                updated_at=now,
            )
        )
        db.flush()

    # ── Chunk planning ────────────────────────────────────────────────────────

    @classmethod
    def plan_chunks(
        cls,
        file_path: str,
        source_type: str,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> tuple[int, int]:
        """
        Count rows and compute chunk count.
        Returns (total_rows, chunk_count).
        """
        parser = get_parser(source_type)
        total = parser.count_rows(file_path)
        chunk_count = max(1, math.ceil(total / chunk_size))
        return total, chunk_count

    # ── Record-level processing ───────────────────────────────────────────────

    @classmethod
    def process_record(
        cls,
        db: Session,
        dataset_record: DatasetRecord,
        raw_row: dict[str, Any],
        source: DatasetSource,
        job: DatasetImportJob,
    ) -> None:
        """
        Full pipeline for one dataset row:
          1. Adapter map_record() → structured payload
          2. Create ParsedCompany from payload
          3. Normalize ParsedCompany fields
          4. CanonicalMatchService.find_match()
          5. CanonicalMergeService.merge_or_create()
          6. Update DatasetRecord linkage
          7. Dispatch verification (fire-and-forget)

        Errors are caught and persisted as FAILED status.
        Never raises — caller handles the return status.
        """
        from app.discovery.adapters.base import DiscoveredCandidate
        from app.discovery.merge.matcher import CanonicalMatchService
        from app.discovery.merge.merger import CanonicalMergeService
        from app.discovery.normalize.service import NormalizationService
        from app.discovery.parse.models import MergeStatus, ParsedCompany
        from app.discovery.parse.service import ParsePersistenceService

        try:
            # ── 1. Map row → structured payload ──────────────────────────────
            mapping_config = _load_json(source.mapping_config_json)
            adapter = DatasetAdapterRegistry.get(source.code)
            payload = adapter.map_record(raw_row, mapping_config)

            if not payload:
                dataset_record.processing_status = DatasetRecordStatus.SKIPPED.value
                dataset_record.error_message = "adapter_returned_none"
                return

            dataset_record.processing_status = DatasetRecordStatus.PARSED.value

            # ── 2. Build DiscoveredCandidate from payload ─────────────────────
            candidate = DiscoveredCandidate(
                source_id=source.code,
                source_record_id=dataset_record.external_record_id,
                company_name=payload.get("company_name"),
                website=payload.get("website"),
                domain=payload.get("domain"),
                description=payload.get("description"),
                industry=payload.get("industry"),
                country=payload.get("country"),
                city=payload.get("city"),
                employee_count_range=payload.get("employee_count_range"),
                founded_year=_int_or_none(payload.get("founded_year")),
                linkedin_url=payload.get("linkedin_url"),
                phone=payload.get("phone"),
                email=payload.get("email"),
                confidence_score=float(payload.get("confidence_score", 0.7)),
                raw_source_data=payload.get("raw_source_data", {}),
            )

            # ── 3. Persist ParsedCompany (reusing parse layer) ────────────────
            parsed_list = ParsePersistenceService.persist_candidates(
                db=db,
                candidates=[candidate],
                source_id=source.code,
                discovery_job_id=None,
                discovery_job_source_id=str(job.id),  # job ID as source context
                raw_artifact_id=None,
            )

            if not parsed_list:
                dataset_record.processing_status = DatasetRecordStatus.SKIPPED.value
                dataset_record.error_message = "parse_persist_returned_empty"
                return

            parsed = parsed_list[0]
            dataset_record.parsed_company_id = str(parsed.id)

            # ── 4. Normalize ──────────────────────────────────────────────────
            NormalizationService.normalize_parsed_company(None, parsed)
            dataset_record.processing_status = DatasetRecordStatus.NORMALIZED.value

            # Compute normalized_key for within-job dedup
            dataset_record.normalized_key = parsed.norm_domain or parsed.norm_name

            db.flush()

            # ── 5. Match → 6. Merge ───────────────────────────────────────────
            match = CanonicalMatchService.find_match(db, parsed)
            company = CanonicalMergeService.merge_or_create(
                db=db,
                parsed=parsed,
                match=match,
                discovery_job_id=None,
                discovery_job_source_id=str(job.id),
            )

            # ── 7. Update DatasetRecord resolution ────────────────────────────
            dataset_record.canonical_company_id = company.id
            dataset_record.processing_status = DatasetRecordStatus.MERGED.value
            dataset_record.confidence = candidate.confidence_score

            db.flush()

            logger.debug(
                "dataset_record_merged: record=%s company=%d merge_status=%s",
                dataset_record.id, company.id, parsed.merge_status,
            )

            # ── 8. Dispatch verification (fire-and-forget) ────────────────────
            _dispatch_verification(str(parsed.id), company.id)

            # ── 9. Dispatch read model refresh (fire-and-forget) ──────────────
            _dispatch_read_model_refresh(company.id)

        except Exception as exc:
            logger.warning(
                "dataset_record_failed: record=%s error=%s",
                dataset_record.id, exc,
            )
            dataset_record.processing_status = DatasetRecordStatus.FAILED.value
            dataset_record.error_message = str(exc)[:1000]


# ── Helpers ───────────────────────────────────────────────────────────────────


def _load_json(json_str: str | None) -> dict | None:
    if not json_str:
        return None
    try:
        return json.loads(json_str)
    except Exception:
        return None


def _int_or_none(val: Any) -> int | None:
    if val is None:
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _dispatch_read_model_refresh(company_id: int) -> None:
    """Fire-and-forget read model refresh after dataset record merge."""
    try:
        from app.read_models.tasks import dispatch_read_model_refresh
        dispatch_read_model_refresh(company_id)
    except Exception as exc:
        logger.error(
            "dataset_read_model_refresh_failed: company=%d error=%s",
            company_id, exc,
        )


def _dispatch_verification(parsed_company_id: str, company_id: int) -> None:
    """Fire-and-forget verification dispatch (same as merge tasks layer)."""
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
    except Exception as exc:
        logger.error(
            "dataset_verification_dispatch_failed: parsed=%s company=%d error=%s",
            parsed_company_id, company_id, exc,
        )
