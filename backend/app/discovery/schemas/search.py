from __future__ import annotations

import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field

from app.schemas.company import CompanyListItem, CompanyListResponse


# ── Database search (existing companies) ─────────────────────────────────────


class DatabaseSearchRequest(BaseModel):
    """
    Searches existing companies in the database (read model).
    No discovery, no crawling — pure DB query with filters.
    """

    query: str = Field(..., min_length=1, max_length=500)
    domain: str | None = None
    industry: str | None = None
    country: str | None = None
    city: str | None = None
    company_size: str | None = None
    score_min: int | None = Field(default=None, ge=0, le=100)
    score_max: int | None = Field(default=None, ge=0, le=100)
    has_verified_email: bool | None = None
    has_verified_phone: bool | None = None
    page: int = Field(default=1, ge=1)
    limit: int = Field(default=20, ge=1, le=100)
    sort_by: str = Field(
        default="updated_at",
        pattern="^(updated_at|name|score|verified)$",
    )


class DatabaseSearchResultItem(BaseModel):
    """Product-friendly serving shape from the read model."""
    company_id: int
    display_name: str | None
    domain: str | None
    website: str | None
    location: str | None
    country: str | None
    industry: str | None
    employee_range: str | None
    score: int | None
    has_verified_email: bool
    verified_email_count: int
    has_verified_phone: bool
    verified_phone_count: int
    has_valid_social: bool
    verification_score: float | None
    signals_count: int
    source_count: int
    last_discovered_at: str | None
    last_verified_at: str | None
    updated_at: str


class DatabaseSearchResponse(BaseModel):
    mode: Literal["database"] = "database"
    items: list[DatabaseSearchResultItem]
    total: int
    page: int
    limit: int
    query: str
    used_read_model: bool = True


# ── Discovery search (new data acquisition) ───────────────────────────────────


class DiscoverySearchRequest(BaseModel):
    """
    Launches a new discovery job across configured source adapters.
    Results are acquired asynchronously; poll job_id for status and results.
    """

    query: str = Field(..., min_length=1, max_length=500)
    industry: str | None = None
    country: str | None = None
    city: str | None = None
    company_size: str | None = None
    max_results: int = Field(default=20, ge=1, le=200)
    max_pages: int = Field(default=3, ge=1, le=10)
    priority: int = Field(
        default=5, ge=1, le=10,
        description="Job priority 1 (low) to 10 (high)."
    )
    source_ids: list[str] | None = Field(
        default=None,
        description="Specific adapter source_ids to use. None = all compatible.",
    )
    source_specific: dict[str, Any] = Field(
        default_factory=dict,
        description="Per-source override params. Key = source_id.",
    )
    timeout_seconds: int = Field(default=300, ge=30, le=1800)


class DiscoverySearchLaunchResponse(BaseModel):
    mode: Literal["discovery"] = "discovery"
    job_id: uuid.UUID
    status: str
    total_sources: int
    message: str


class AutoSearchRequest(BaseModel):
    """
    Intelligent search entrypoint.
    mode=auto executes query intelligence plan before running DB/discovery.
    mode=database or mode=discovery are accepted for explicit forcing.
    """

    query: str = Field(..., min_length=1, max_length=500)
    mode: Literal["database", "discovery", "auto"] = "auto"
    domain: str | None = None
    industry: str | None = None
    country: str | None = None
    city: str | None = None
    company_size: str | None = None
    has_verified_email: bool | None = None
    has_verified_phone: bool | None = None
    page: int = Field(default=1, ge=1)
    limit: int = Field(default=20, ge=1, le=100)
    source_ids: list[str] | None = Field(
        default=None,
        description="Optional explicit source allow-list for discovery-capable paths.",
    )
    timeout_seconds: int = Field(default=300, ge=30, le=1800)


class SearchPlanSummary(BaseModel):
    selected_mode: str
    strategy_outcome: str
    reasoning: list[str] = Field(default_factory=list)
    selected_sources: list[str] = Field(default_factory=list)
    budget_total: int | None = None
    coverage_estimated_count: int | None = None
    coverage_threshold: int | None = None


class AutoSearchResponse(BaseModel):
    mode: Literal["auto"] = "auto"
    selected_mode: Literal["database", "discovery", "hybrid"]
    strategy_outcome: str
    items: list[DatabaseSearchResultItem] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    limit: int = 20
    used_read_model: bool = True
    discovery_started: bool = False
    discovery_job_id: uuid.UUID | None = None
    plan: SearchPlanSummary


# ── Source registry ───────────────────────────────────────────────────────────


class SourceCapabilitiesResponse(BaseModel):
    supports_keyword_search: bool
    supports_filter_by_industry: bool
    supports_filter_by_country: bool
    supports_filter_by_size: bool
    supports_pagination: bool
    supports_detail_page: bool
    returns_contact_data: bool
    max_results_per_query: int | None
    requires_authentication: bool
    requires_browser_rendering: bool


class SourceInfo(BaseModel):
    source_id: str
    name: str
    source_type: str
    is_enabled: bool
    homepage: str | None
    notes: str | None
    capabilities: SourceCapabilitiesResponse


class SourceRegistryResponse(BaseModel):
    sources: list[SourceInfo]
    total: int
