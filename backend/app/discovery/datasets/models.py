"""
Dataset Ingestion Layer — domain models.

Three core tables:
  dataset_sources      — registered dataset/open-data source descriptors
  dataset_import_jobs  — one batch import run per source invocation
  dataset_records      — one row per input record within a job

Architectural boundary:
  - This layer is INDEPENDENT of the fetch layer (no FetchRequest/CrawlRun)
  - Reuses normalization / canonical merge / field_provenance / verification
  - Has its own status models, job lifecycle, and chunk-based processing

Design decisions:
- UUIDs as string PKs (consistent with parse/verification layers)
- mapping_config_json on DatasetSource drives field remapping per source
- raw_payload_json on DatasetRecord preserves exact original row for debugging
- normalized_key enables cross-job dedup (same domain → skip or merge)
- processing_status tracks per-record state through the pipeline
- chunk_id groups records for bounded task execution
"""
from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


# ── Enumerations ──────────────────────────────────────────────────────────────


class DatasetSourceType(str, Enum):
    CSV = "csv"
    JSON = "json"
    JSONL = "jsonl"
    API_DUMP = "api_dump"
    OTHER = "other"


class DatasetImportJobStatus(str, Enum):
    PENDING = "pending"        # created, not yet dispatched
    RUNNING = "running"        # chunks being processed
    PARTIAL = "partial"        # finished with some failures
    COMPLETED = "completed"    # all records processed successfully
    FAILED = "failed"          # fatal job-level failure
    CANCELLED = "cancelled"    # explicitly stopped


class DatasetRecordStatus(str, Enum):
    PENDING = "pending"        # created, not yet processed
    PARSED = "parsed"          # row structure validated
    NORMALIZED = "normalized"  # normalization applied
    MERGED = "merged"          # canonical company created/updated
    FAILED = "failed"          # unrecoverable error
    SKIPPED = "skipped"        # intentionally skipped (empty, dedup, etc.)


# ── DatasetSource ─────────────────────────────────────────────────────────────


class DatasetSource(Base):
    """
    Registered descriptor for a known dataset or open-data file source.

    Examples:
      - "apollo_export" — an Apollo.io CSV export
      - "crunchbase_lite" — Crunchbase free data dump
      - "generic_csv" — user-provided CSV with standard column names
      - "linkedin_export" — LinkedIn company export CSV

    mapping_config_json controls how raw row fields map to internal schema.
    Format (example):
      {
        "field_map": {
          "Company Name": "company_name",
          "Website": "website",
          "Domain": "domain",
          "LinkedIn": "linkedin_url",
          "Industry": "industry",
          "Country": "country",
          "City": "city",
          "Employees": "employee_count_range",
          "Phone": "phone",
          "Email": "email"
        },
        "external_id_field": "Company ID",
        "confidence": 0.8
      }
    """

    __tablename__ = "dataset_sources"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    code: Mapped[str] = mapped_column(String(100), unique=True, nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    source_type: Mapped[str] = mapped_column(
        String(50), nullable=False, default=DatasetSourceType.CSV.value
    )
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    origin_url: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    # JSON-serialized field mapping config
    mapping_config_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Higher = preferred for dedup when same domain from multiple datasets
    default_priority: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # Free-form metadata (e.g. schema version, license, download date)
    metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=datetime.utcnow, onupdate=datetime.utcnow
    )

    import_jobs: Mapped[list["DatasetImportJob"]] = relationship(
        "DatasetImportJob", back_populates="dataset_source"
    )


# ── DatasetImportJob ──────────────────────────────────────────────────────────


class DatasetImportJob(Base):
    """
    One batch ingestion run for a specific dataset source.

    Lifecycle:
      PENDING → RUNNING → (COMPLETED | PARTIAL | FAILED | CANCELLED)

    Chunk processing:
      The job is split into N chunks. Each chunk processes a bounded range
      of rows from the input file. chunk_count tracks how many were dispatched.
      Finalization checks all chunks are done before marking job terminal.
    """

    __tablename__ = "dataset_import_jobs"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    dataset_source_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("dataset_sources.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=DatasetImportJobStatus.PENDING.value,
        index=True,
    )

    # Input reference — local file path or external key
    input_path: Mapped[str] = mapped_column(String(2000), nullable=False)
    file_name: Mapped[str | None] = mapped_column(String(500), nullable=True)

    # Progress counters
    total_records: Mapped[int | None] = mapped_column(Integer, nullable=True)
    processed_records: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    successful_records: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_records: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_records: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    chunk_count: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # Timing
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Runtime overrides: chunk_size, dry_run, etc.
    config_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=datetime.utcnow, onupdate=datetime.utcnow
    )

    dataset_source: Mapped["DatasetSource"] = relationship(
        "DatasetSource", back_populates="import_jobs"
    )
    records: Mapped[list["DatasetRecord"]] = relationship(
        "DatasetRecord", back_populates="import_job"
    )


# ── DatasetRecord ─────────────────────────────────────────────────────────────


class DatasetRecord(Base):
    """
    One input row within a DatasetImportJob.

    Preserves:
      - raw_payload_json: original row for debugging/reprocessing
      - normalized_key: domain or name-based dedup key
      - parsed_company_id: link into the parse layer (reuses ParsedCompany)
      - canonical_company_id: resolved Company.id after merge

    The processing_status field tracks progress through the pipeline:
      PENDING → PARSED → NORMALIZED → MERGED
      or → FAILED / SKIPPED

    external_record_id is the source's own ID (if available), used for
    cross-job dedup: same source_id + external_record_id should not create
    duplicate canonical records.
    """

    __tablename__ = "dataset_records"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    dataset_import_job_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("dataset_import_jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    dataset_source_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("dataset_sources.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )

    # Source row identity (for cross-job dedup)
    external_record_id: Mapped[str | None] = mapped_column(
        String(500), nullable=True, index=True
    )
    # Normalized domain or name — for within-job dedup
    normalized_key: Mapped[str | None] = mapped_column(
        String(500), nullable=True, index=True
    )

    # Exact original row data (JSON string)
    raw_payload_json: Mapped[str] = mapped_column(Text, nullable=False)

    processing_status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=DatasetRecordStatus.PENDING.value,
        index=True,
    )

    # Resolution linkage
    parsed_company_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey("parsed_companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    canonical_company_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # Position within job
    row_number: Mapped[int | None] = mapped_column(Integer, nullable=True)
    chunk_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)

    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=datetime.utcnow, onupdate=datetime.utcnow
    )

    import_job: Mapped["DatasetImportJob"] = relationship(
        "DatasetImportJob", back_populates="records"
    )
