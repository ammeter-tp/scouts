import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import DateTime, ForeignKey, Integer, String
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class NormalizationStatus(str, Enum):
    PENDING = "pending"
    NORMALIZED = "normalized"
    SKIPPED = "skipped"
    FAILED = "failed"


class DiscoveryJobResult(Base):
    """
    Individual discovered candidate record.
    Stores raw CandidateRecord snapshot from adapter.
    company_id is populated by the canonical merge pipeline after processing.
    parsed_company_id links to the ParsedCompany row created by ParsePersistenceService.
    """

    __tablename__ = "discovery_job_results"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("discovery_jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    job_source_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("discovery_job_sources.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # Populated after normalization; null until canonical merge pipeline runs
    company_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    # Link to the ParsedCompany this result was derived from (nullable for legacy rows)
    parsed_company_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey("parsed_companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    # Full DiscoveredCandidate snapshot — preserved as-is from adapter output
    candidate_data: Mapped[dict] = mapped_column(JSONB, nullable=False)

    source_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    source_record_id: Mapped[str | None] = mapped_column(String(255), nullable=True)

    normalization_status: Mapped[str] = mapped_column(
        String(50),
        default=NormalizationStatus.PENDING.value,
        nullable=False,
        index=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, nullable=False
    )

    job: Mapped["DiscoveryJob"] = relationship(
        "DiscoveryJob", back_populates="results"
    )
    job_source: Mapped["DiscoveryJobSource"] = relationship(
        "DiscoveryJobSource", back_populates="results"
    )
