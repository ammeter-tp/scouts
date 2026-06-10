"""
Dataset Ingestion API Router

Endpoints:
  POST /datasets/import              — create + start a new dataset import job
  GET  /datasets/import/{job_id}     — get job status and progress
  GET  /datasets/import              — list import jobs (filterable)
  GET  /datasets/sources             — list registered dataset sources

Authentication:
  All endpoints require Bearer token (same as rest of API).

Usage:
  POST /datasets/import
    body: { "source_code": "apollo_export", "input_path": "/data/export.csv" }
    → creates DatasetImportJob and dispatches start_dataset_import_job

  GET /datasets/import/{job_id}
    → returns job status, progress counters, source info

TODO Phase 2: POST /datasets/sources to register new sources programmatically
TODO Phase 2: POST /datasets/import/{job_id}/cancel
TODO Phase 2: GET /datasets/import/{job_id}/errors — paginated failed records
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, field_validator
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.db.session import get_db
from app.discovery.datasets.models import DatasetImportJob, DatasetSource
from app.discovery.datasets.service import DatasetImportService
from app.core.queues import Q_DATASET_IMPORT
from app.discovery.datasets.tasks import start_dataset_import_job
from app.models.user import User

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/datasets", tags=["datasets"])


# ── Request / Response schemas ────────────────────────────────────────────────


class DatasetImportRequest(BaseModel):
    source_code: str
    input_path: str
    config: dict | None = None

    @field_validator("source_code")
    @classmethod
    def validate_source_code(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("source_code must not be empty")
        return v

    @field_validator("input_path")
    @classmethod
    def validate_input_path(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("input_path must not be empty")
        return v


class DatasetSourceResponse(BaseModel):
    id: str
    code: str
    name: str
    description: str | None
    source_type: str
    enabled: bool
    origin_url: str | None
    default_priority: int | None

    model_config = {"from_attributes": True}


class DatasetImportJobResponse(BaseModel):
    id: str
    source_code: str
    source_name: str
    status: str
    input_path: str
    file_name: str | None
    total_records: int | None
    processed_records: int
    successful_records: int
    failed_records: int
    skipped_records: int
    chunk_count: int | None
    started_at: str | None
    finished_at: str | None
    error_message: str | None
    created_at: str

    model_config = {"from_attributes": True}

    @classmethod
    def from_job(cls, job: DatasetImportJob) -> "DatasetImportJobResponse":
        source = job.dataset_source
        return cls(
            id=job.id,
            source_code=source.code if source else "unknown",
            source_name=source.name if source else "unknown",
            status=job.status,
            input_path=job.input_path,
            file_name=job.file_name,
            total_records=job.total_records,
            processed_records=job.processed_records,
            successful_records=job.successful_records,
            failed_records=job.failed_records,
            skipped_records=job.skipped_records,
            chunk_count=job.chunk_count,
            started_at=job.started_at.isoformat() if job.started_at else None,
            finished_at=job.finished_at.isoformat() if job.finished_at else None,
            error_message=job.error_message,
            created_at=job.created_at.isoformat(),
        )


# ── Endpoints ─────────────────────────────────────────────────────────────────


@router.post(
    "/import",
    response_model=DatasetImportJobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Create and start a dataset import job",
)
def create_import_job(
    body: DatasetImportRequest,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DatasetImportJobResponse:
    """
    Create a DatasetImportJob and enqueue the async import pipeline.

    Returns job details with status=PENDING. Poll GET /datasets/import/{job_id}
    to track progress.
    """
    try:
        job = DatasetImportService.create_import_job(
            db=db,
            source_code=body.source_code,
            input_path=body.input_path,
            config=body.config,
        )
        db.commit()
    except FileNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))
    except Exception as exc:
        logger.exception("create_import_job_error: source=%s", body.source_code)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to create import job",
        )

    # Dispatch async task
    try:
        start_dataset_import_job.apply_async(
            kwargs={"job_id": str(job.id)},
            queue=Q_DATASET_IMPORT,
        )
        logger.info(
            "dataset_import_enqueued: job=%s source=%s file=%s",
            job.id, body.source_code, body.input_path,
        )
    except Exception as exc:
        logger.error(
            "dataset_import_dispatch_failed: job=%s error=%s", job.id, exc
        )
        # Job is created; operator can re-dispatch manually

    # Reload with relationship
    db.refresh(job)
    return DatasetImportJobResponse.from_job(job)


@router.get(
    "/import/{job_id}",
    response_model=DatasetImportJobResponse,
    summary="Get dataset import job status and progress",
)
def get_import_job(
    job_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> DatasetImportJobResponse:
    job = DatasetImportService.get_job(db, job_id)
    if not job:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Import job '{job_id}' not found",
        )
    return DatasetImportJobResponse.from_job(job)


@router.get(
    "/import",
    response_model=list[DatasetImportJobResponse],
    summary="List dataset import jobs",
)
def list_import_jobs(
    source_code: str | None = Query(default=None, description="Filter by source code"),
    job_status: str | None = Query(default=None, alias="status"),
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=20, ge=1, le=100),
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> list[DatasetImportJobResponse]:
    jobs = DatasetImportService.list_jobs(
        db=db,
        source_code=source_code,
        status=job_status,
        page=page,
        limit=limit,
    )
    return [DatasetImportJobResponse.from_job(j) for j in jobs]


@router.get(
    "/sources",
    response_model=list[DatasetSourceResponse],
    summary="List registered dataset sources",
)
def list_sources(
    enabled_only: bool = Query(default=True),
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
) -> list[DatasetSourceResponse]:
    q = db.query(DatasetSource)
    if enabled_only:
        q = q.filter(DatasetSource.enabled.is_(True))
    sources = q.order_by(DatasetSource.name).all()
    return [DatasetSourceResponse.model_validate(s) for s in sources]
