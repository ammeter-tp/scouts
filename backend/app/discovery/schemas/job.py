from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class DiscoveryJobCreate(BaseModel):
    """Internal schema — used by DiscoveryService, not exposed directly in API."""

    query: str = Field(..., min_length=1, max_length=500)
    industry: str | None = None
    country: str | None = None
    city: str | None = None
    company_size: str | None = None
    max_results: int = Field(default=20, ge=1, le=200)
    max_pages: int = Field(default=3, ge=1, le=10)
    priority: int = Field(default=5, ge=1, le=10)
    source_ids: list[str] | None = None          # None = use all compatible
    source_budgets: dict[str, int] | None = None
    source_specific: dict[str, Any] = Field(default_factory=dict)
    timeout_seconds: int = Field(default=300, ge=30, le=1800)


class DiscoveryJobSourceResponse(BaseModel):
    id: uuid.UUID
    source_id: str
    status: str
    retry_count: int
    max_retries: int
    max_results: int
    raw_result_count: int
    normalized_result_count: int
    error_code: str | None
    error_message: str | None
    fetch_duration_ms: int | None
    parse_duration_ms: int | None
    queued_at: datetime | None
    started_at: datetime | None
    completed_at: datetime | None

    model_config = {"from_attributes": True}


class DiscoveryJobResponse(BaseModel):
    id: uuid.UUID
    status: str
    priority: int
    total_sources: int
    completed_sources: int
    failed_sources: int
    active_sources: int
    result_count: int
    normalized_count: int
    max_total_results: int
    timeout_seconds: int
    search_params: dict[str, Any]
    trace_id: str | None
    error_message: str | None
    started_at: datetime | None
    completed_at: datetime | None
    created_at: datetime
    updated_at: datetime
    sources: list[DiscoveryJobSourceResponse] = []

    model_config = {"from_attributes": True}


class DiscoveryJobProgressResponse(BaseModel):
    """Lightweight polling response for job status polling."""

    job_id: uuid.UUID
    status: str
    total_sources: int
    completed_sources: int
    failed_sources: int
    active_sources: int
    result_count: int
    progress_pct: float
    has_partial_results: bool
    started_at: datetime | None
    completed_at: datetime | None
    created_at: datetime

    model_config = {"from_attributes": True}


class DiscoveredCandidateResponse(BaseModel):
    """Serialized DiscoveredCandidate for API responses."""

    source_id: str
    source_record_id: str | None
    company_name: str | None
    website: str | None
    domain: str | None
    description: str | None
    industry: str | None
    country: str | None
    city: str | None
    employee_count_range: str | None
    founded_year: int | None
    linkedin_url: str | None
    phone: str | None
    email: str | None
    tags: list[str]
    confidence_score: float | None


class DiscoveryJobResultResponse(BaseModel):
    id: uuid.UUID
    job_id: uuid.UUID
    job_source_id: uuid.UUID
    company_id: int | None
    source_id: str
    source_record_id: str | None
    normalization_status: str
    candidate: DiscoveredCandidateResponse
    created_at: datetime

    model_config = {"from_attributes": True}

    @classmethod
    def from_orm_row(cls, row: Any) -> "DiscoveryJobResultResponse":
        data = row.candidate_data or {}
        candidate = DiscoveredCandidateResponse(
            source_id=data.get("source_id", row.source_id),
            source_record_id=data.get("source_record_id"),
            company_name=data.get("company_name"),
            website=data.get("website"),
            domain=data.get("domain"),
            description=data.get("description"),
            industry=data.get("industry"),
            country=data.get("country"),
            city=data.get("city"),
            employee_count_range=data.get("employee_count_range"),
            founded_year=data.get("founded_year"),
            linkedin_url=data.get("linkedin_url"),
            phone=data.get("phone"),
            email=data.get("email"),
            tags=data.get("tags", []),
            confidence_score=data.get("confidence_score"),
        )
        return cls(
            id=row.id,
            job_id=row.job_id,
            job_source_id=row.job_source_id,
            company_id=row.company_id,
            source_id=row.source_id,
            source_record_id=row.source_record_id,
            normalization_status=row.normalization_status,
            candidate=candidate,
            created_at=row.created_at,
        )


class DiscoveryJobResultsPage(BaseModel):
    job_id: uuid.UUID
    status: str
    items: list[DiscoveryJobResultResponse]
    total: int
    page: int
    limit: int
    result_count: int
    progress_pct: float
    has_partial_results: bool
