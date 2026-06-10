from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

SearchMode = Literal["database", "discovery", "auto"]
StrategyOutcome = Literal[
    "DATABASE_ONLY",
    "DISCOVERY_ONLY",
    "DATABASE_THEN_DISCOVERY",
    "DATABASE_WITH_DISCOVERY_FALLBACK",
]


class InferredIntent(BaseModel):
    wants_fresh_data: bool = False
    broad_query: bool = False
    specific_query: bool = False
    likely_service_lookup: bool = False
    likely_company_lookup: bool = False


class StructuredQuery(BaseModel):
    raw_text: str
    normalized_text: str
    keywords: list[str] = Field(default_factory=list)
    industries: list[str] = Field(default_factory=list)
    locations: list[str] = Field(default_factory=list)
    company_size: str | None = None
    service_categories: list[str] = Field(default_factory=list)
    website_required: bool = False
    contact_required: bool = False
    desired_limit: int = 20
    inferred_intent: InferredIntent = Field(default_factory=InferredIntent)
    interpretation_confidence: float = Field(default=0.5, ge=0.0, le=1.0)


class CoverageEstimate(BaseModel):
    estimated_count: int
    sample_count: int
    sample_verified_ratio: float = Field(default=0.0, ge=0.0, le=1.0)
    sample_fresh_ratio: float = Field(default=0.0, ge=0.0, le=1.0)
    has_enough_coverage: bool
    threshold_count: int


class SourcePlanItem(BaseModel):
    source_id: str
    priority: int
    budget: int
    rationale: str
    health_status: str
    supports_contact_data: bool
    requires_browser: bool


class DatabasePhaseConfig(BaseModel):
    enabled: bool = True
    page: int = 1
    limit: int = 20
    min_acceptable_results: int = 10


class DiscoveryPhaseConfig(BaseModel):
    enabled: bool = False
    max_results: int = 20
    max_pages: int = 3
    source_ids: list[str] = Field(default_factory=list)
    source_budgets: dict[str, int] = Field(default_factory=dict)


class BudgetSummary(BaseModel):
    total_budget: int
    max_total_budget: int
    per_source_cap: int


class SearchPlan(BaseModel):
    selected_mode: SearchMode
    strategy_outcome: StrategyOutcome
    normalized_query: StructuredQuery
    source_plan: list[SourcePlanItem] = Field(default_factory=list)
    database_phase: DatabasePhaseConfig = Field(default_factory=DatabasePhaseConfig)
    discovery_phase: DiscoveryPhaseConfig = Field(default_factory=DiscoveryPhaseConfig)
    coverage: CoverageEstimate | None = None
    budget: BudgetSummary | None = None
    reasoning: list[str] = Field(default_factory=list)
