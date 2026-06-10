"""
Fetch Layer — SQLAlchemy models.

Tables:
  crawl_runs        — one logical execution batch per source adapter run
  fetch_requests    — materialized work items (one per URL)
  fetch_results     — outcome metadata per request execution
  raw_artifacts     — references to stored response bodies

Design rules:
- fetch_requests drives execution: one row → one HTTP call (or stub)
- fetch_results are append-only: multiple retries produce multiple rows
- raw_artifacts keep content out of PostgreSQL: only size/path/checksum live here
- crawl_runs aggregate progress: counters are recomputable from fetch_requests
"""
from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


# ── Enumerations ──────────────────────────────────────────────────────────────


class CrawlRunStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    PARTIAL = "partial"


class CrawlRunType(str, Enum):
    SEARCH = "search"
    DETAIL = "detail"
    ENRICHMENT = "enrichment"
    OTHER = "other"


class FetchRequestStatus(str, Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    SUCCESS = "success"
    FAILED = "failed"
    RETRY = "retry"        # transient — scheduled for retry
    DROPPED = "dropped"    # permanently abandoned after max retries


class FetchRequestType(str, Enum):
    SEARCH = "search"
    DETAIL = "detail"
    ENRICHMENT = "enrichment"


class RawArtifactType(str, Enum):
    HTML = "html"
    JSON = "json"
    TEXT = "text"
    OTHER = "other"


class StorageBackend(str, Enum):
    LOCAL_FS = "local_fs"
    S3 = "s3"
    GCS = "gcs"
    MEMORY = "memory"    # test/dev only


# ── crawl_runs ────────────────────────────────────────────────────────────────


class CrawlRun(Base):
    """
    One logical execution batch for a (discovery_job_source, source_adapter) pair.
    One DiscoveryJobSource → one or more CrawlRuns (initial + detail passes).
    """

    __tablename__ = "crawl_runs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    # Nullable: crawl runs can exist outside discovery context (enrichment jobs)
    discovery_job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("discovery_jobs.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    discovery_job_source_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("discovery_job_sources.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    source_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    run_type: Mapped[str] = mapped_column(
        String(50), default=CrawlRunType.SEARCH.value, nullable=False
    )
    status: Mapped[str] = mapped_column(
        String(50), default=CrawlRunStatus.PENDING.value, nullable=False, index=True
    )

    # Counters — maintained by FetchService.update_crawl_run_progress()
    total_requests: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    completed_requests: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    failed_requests: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Arbitrary context (adapter metadata, rate-policy hints, search params snapshot)
    metadata_json: Mapped[dict] = mapped_column(
        JSONB, nullable=False, server_default="{}"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
        nullable=False,
    )

    fetch_requests: Mapped[list["FetchRequest"]] = relationship(
        "FetchRequest", back_populates="crawl_run", cascade="all, delete-orphan"
    )


# ── fetch_requests ────────────────────────────────────────────────────────────


class FetchRequest(Base):
    """
    One materialized work item: a single URL to fetch.
    Produced by FetchService from adapter FetchRequestSpec.
    Status drives retry/drop decisions at orchestration level.
    """

    __tablename__ = "fetch_requests"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    crawl_run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("crawl_runs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    source_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    url: Mapped[str] = mapped_column(String(2000), nullable=False)
    # Extracted domain for rate-limiting and dedup lookups
    domain: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    request_type: Mapped[str] = mapped_column(
        String(50), default=FetchRequestType.SEARCH.value, nullable=False
    )
    method: Mapped[str] = mapped_column(String(10), default="GET", nullable=False)
    # Named header set for rotation (Phase 2: "default", "mobile", "bot_mimic")
    headers_profile: Mapped[str | None] = mapped_column(String(100), nullable=True)
    # Flag for Phase 2 browser queue routing
    requires_browser: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, default=5, nullable=False)
    status: Mapped[str] = mapped_column(
        String(50),
        default=FetchRequestStatus.PENDING.value,
        nullable=False,
        index=True,
    )
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(Integer, default=3, nullable=False)
    # Content-addressable dedup key (hash of url + source_id + query params)
    dedupe_key: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    # Spec metadata forwarded to parser (page_type, page_number, etc.)
    metadata_json: Mapped[dict] = mapped_column(
        JSONB, nullable=False, server_default="{}"
    )
    # Celery task reference for revoke/cancel
    celery_task_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    scheduled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )

    crawl_run: Mapped["CrawlRun"] = relationship(
        "CrawlRun", back_populates="fetch_requests"
    )
    fetch_results: Mapped[list["FetchResult"]] = relationship(
        "FetchResult", back_populates="fetch_request", cascade="all, delete-orphan"
    )


# ── fetch_results ─────────────────────────────────────────────────────────────


class FetchResult(Base):
    """
    Outcome of one fetch execution attempt.
    Multiple rows can exist per FetchRequest (one per retry attempt).
    The latest SUCCESS result is the authoritative one.
    """

    __tablename__ = "fetch_results"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    fetch_request_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("fetch_requests.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    status_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    success: Mapped[bool] = mapped_column(Boolean, nullable=False)
    latency_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    content_type: Mapped[str | None] = mapped_column(String(255), nullable=True)
    body_size: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # True if response pattern suggests anti-scraping (for future classifier)
    blocked: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    # TIMEOUT | NETWORK_ERROR | HTTP_ERROR | EMPTY | BLOCKED | UNKNOWN
    error_type: Mapped[str | None] = mapped_column(String(50), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Attempt number (1-based) for this fetch_request
    attempt: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )

    fetch_request: Mapped["FetchRequest"] = relationship(
        "FetchRequest", back_populates="fetch_results"
    )
    raw_artifact: Mapped["RawArtifact | None"] = relationship(
        "RawArtifact",
        back_populates="fetch_result",
        uselist=False,
        cascade="all, delete-orphan",
    )


# ── raw_artifacts ─────────────────────────────────────────────────────────────


class RawArtifact(Base):
    """
    Metadata record for a stored raw response body.
    Actual content lives in storage_backend (filesystem, S3, etc.).
    The DB row is the index; the content is the payload.

    One FetchResult → at most one RawArtifact.
    Empty responses (204, 304, stubs) do not produce an artifact.
    """

    __tablename__ = "raw_artifacts"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    fetch_result_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("fetch_results.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,    # one artifact per result
        index=True,
    )
    source_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    artifact_type: Mapped[str] = mapped_column(
        String(50), default=RawArtifactType.OTHER.value, nullable=False
    )
    # "local_fs" | "s3" | "gcs" | "memory"
    storage_backend: Mapped[str] = mapped_column(String(50), nullable=False)
    # Full path or object key within the storage backend
    storage_path: Mapped[str] = mapped_column(String(1000), nullable=False)
    # SHA-256 hex digest of the stored content (optional, for integrity checks)
    checksum: Mapped[str | None] = mapped_column(String(64), nullable=True)
    content_type: Mapped[str | None] = mapped_column(String(255), nullable=True)
    size_bytes: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )

    fetch_result: Mapped["FetchResult"] = relationship(
        "FetchResult", back_populates="raw_artifact"
    )
