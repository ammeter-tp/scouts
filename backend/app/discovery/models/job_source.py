import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class DiscoveryJobSourceStatus(str, Enum):
    PENDING = "pending"
    QUEUED = "queued"
    RUNNING = "running"
    FETCHING = "fetching"
    PARSING = "parsing"
    NORMALIZING = "normalizing"
    SUCCESS = "success"
    FAILED = "failed"
    EXHAUSTED = "exhausted"     # retry_count >= max_retries
    SKIPPED = "skipped"         # budget=0 or source disabled
    TIMEOUT = "timeout"         # watchdog detected stall
    RATE_LIMITED = "rate_limited"
    BLOCKED = "blocked"
    PARSE_ERROR = "parse_error"  # adapter schema mismatch — no retry, alert


class DiscoveryJobSource(Base):
    """
    Per-source execution unit within a DiscoveryJob.
    Each instance tracks the lifecycle of a single source adapter run.
    """

    __tablename__ = "discovery_job_sources"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("discovery_jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # source_id is the adapter slug — no FK constraint to allow
    # adapters to exist without a DB discovery_sources row
    source_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    status: Mapped[str] = mapped_column(
        String(50),
        default=DiscoveryJobSourceStatus.PENDING.value,
        nullable=False,
        index=True,
    )

    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(Integer, default=3, nullable=False)

    # Budget per source
    max_results: Mapped[int] = mapped_column(Integer, default=20, nullable=False)
    max_pages: Mapped[int] = mapped_column(Integer, default=3, nullable=False)

    # Result counters
    raw_result_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    normalized_result_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    # Error info
    error_code: Mapped[str | None] = mapped_column(String(50), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Timing (ms)
    fetch_duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    parse_duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # Celery task reference for revoke/cancel
    celery_task_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    queued_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Populated by orchestrator when scheduling a delayed retry
    next_retry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    job: Mapped["DiscoveryJob"] = relationship(
        "DiscoveryJob", back_populates="job_sources"
    )
    results: Mapped[list["DiscoveryJobResult"]] = relationship(
        "DiscoveryJobResult", back_populates="job_source", cascade="all, delete-orphan"
    )
