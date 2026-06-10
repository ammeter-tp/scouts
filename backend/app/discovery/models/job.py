import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class DiscoveryJobStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    PARTIAL = "partial"
    FAILED = "failed"
    CANCELLED = "cancelled"
    STUCK = "stuck"


class DiscoveryJob(Base):
    """
    Top-level discovery job.
    Created per user search request; fans out to DiscoveryJobSource per source.
    """

    __tablename__ = "discovery_jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    user_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    status: Mapped[str] = mapped_column(
        String(50),
        default=DiscoveryJobStatus.PENDING.value,
        nullable=False,
        index=True,
    )
    # Original search parameters from user request (normalized)
    search_params: Mapped[dict] = mapped_column(JSONB, nullable=False)

    priority: Mapped[int] = mapped_column(Integer, default=5, nullable=False)

    # Counters updated via atomic SQL increments during fan-in
    # and recomputed by refresh_job_progress for consistency
    total_sources: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    completed_sources: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    failed_sources: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    # active_sources: sources currently queued / running (not yet terminal)
    active_sources: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    result_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    normalized_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    # Budget constraints
    max_total_results: Mapped[int] = mapped_column(Integer, default=100, nullable=False)
    timeout_seconds: Mapped[int] = mapped_column(Integer, default=300, nullable=False)

    # Tracing / debug
    trace_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)

    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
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

    job_sources: Mapped[list["DiscoveryJobSource"]] = relationship(
        "DiscoveryJobSource", back_populates="job", cascade="all, delete-orphan"
    )
    results: Mapped[list["DiscoveryJobResult"]] = relationship(
        "DiscoveryJobResult", back_populates="job", cascade="all, delete-orphan"
    )
