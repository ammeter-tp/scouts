"""
Source Adapter Layer — base contracts.

Design rules enforced here:
- Adapter does NOT perform HTTP/browser fetching.
- Adapter does NOT manage queues.
- Adapter does NOT save directly to DB.
- Adapter does NOT perform canonical merge.
- Adapter does NOT do verification.
- Adapter only defines: request building, parsing, source metadata,
  rate policy hints, and source-specific error classification.
- All methods are pure (no I/O side effects).
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any


# ── Enumerations ──────────────────────────────────────────────────────────────


class SourceType(str, Enum):
    WEBSITE = "website"
    DIRECTORY = "directory"
    DATASET = "dataset"
    SEARCH_ENGINE = "search_engine"
    MAP_SERVICE = "map_service"
    SOCIAL = "social"
    API = "api"


class AdapterErrorCode(str, Enum):
    RATE_LIMITED = "rate_limited"
    NOT_FOUND = "not_found"
    PARSE_ERROR = "parse_error"       # adapter schema mismatch — no retry, alert
    AUTH_ERROR = "auth_error"
    TIMEOUT = "timeout"
    BLOCKED = "blocked"               # IP/fingerprint blocked — retry + proxy rotate
    EMPTY_RESULT = "empty_result"     # valid response, zero records
    UNKNOWN = "unknown"


class BackoffStrategy(str, Enum):
    LINEAR = "linear"
    EXPONENTIAL = "exponential"
    NONE = "none"


# ── Capability / policy declarations ──────────────────────────────────────────


@dataclass
class SourceCapabilities:
    """
    Declared by each adapter; used by Orchestrator for source selection.
    Does NOT drive runtime behaviour — only routing decisions.
    """

    supports_keyword_search: bool = False
    supports_filter_by_industry: bool = False
    supports_filter_by_country: bool = False
    supports_filter_by_size: bool = False
    supports_pagination: bool = False
    supports_detail_page: bool = False
    returns_contact_data: bool = False
    returns_tech_stack: bool = False
    returns_funding_data: bool = False
    max_results_per_query: int | None = None
    requires_authentication: bool = False
    requires_browser_rendering: bool = False


@dataclass
class RatePolicyHint:
    """
    Declared by adapter; enforced by Fetcher and Orchestrator.
    Adapter declares — infrastructure applies.
    """

    requests_per_minute: int | None = None
    requests_per_day: int | None = None
    min_delay_between_requests_ms: int = 1000
    max_concurrent_requests: int = 1
    requires_rotating_proxy: bool = False
    backoff_strategy: BackoffStrategy = BackoffStrategy.EXPONENTIAL


@dataclass
class SourceMetadata:
    """Static descriptor for a source. Never changes at runtime."""

    source_id: str
    name: str
    source_type: SourceType
    homepage: str | None = None
    documentation_url: str | None = None
    notes: str | None = None


# ── Input contracts ───────────────────────────────────────────────────────────


@dataclass
class DiscoveryQuery:
    """
    Normalized input passed to every adapter.
    Orchestrator builds this from user SearchParams before calling adapter.
    `source_specific` is an escape hatch for adapter-specific overrides.
    """

    query: str
    industry: str | None = None
    country: str | None = None
    city: str | None = None
    company_size: str | None = None
    max_results: int = 20
    max_pages: int = 3
    page_token: str | None = None
    source_specific: dict[str, Any] = field(default_factory=dict)


@dataclass
class AdapterContext:
    """
    Runtime execution context injected by Orchestrator at call time.
    Carries job/source IDs and proxy/timeout hints from infrastructure.
    """

    job_id: str
    job_source_id: str
    use_proxy: bool = False
    proxy_url: str | None = None
    timeout_seconds: int = 30
    extra: dict[str, Any] = field(default_factory=dict)


# ── Output contracts ──────────────────────────────────────────────────────────


@dataclass
class FetchRequestSpec:
    """
    Specification for a single HTTP request.
    Produced by adapter; consumed by Fetcher.
    Adapter never executes this — it only constructs it.
    """

    url: str
    method: str = "GET"
    headers: dict[str, str] = field(default_factory=dict)
    params: dict[str, str] | None = None
    body: dict | str | None = None
    timeout_seconds: int = 30
    requires_browser_rendering: bool = False
    # Arbitrary metadata propagated from adapter to parser context
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class RawResponse:
    """
    Raw HTTP response from Fetcher.
    Passed back to adapter.parse_search_response() / parse_detail_response().
    """

    status_code: int
    headers: dict[str, str]
    body: bytes
    fetched_at: datetime
    source_url: str
    fetch_duration_ms: int = 0
    # Carries FetchRequestSpec.metadata forward for context
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class DiscoveredCandidate:
    """
    Unified candidate record.  Output of all adapter parse methods.
    This is NOT a final Company entity — Normalizer/Verifier process it further.
    raw_source_data is mandatory and must contain full original fields without loss.
    """

    source_id: str
    source_record_id: str | None = None
    company_name: str | None = None
    website: str | None = None
    domain: str | None = None
    description: str | None = None
    industry: str | None = None
    country: str | None = None
    city: str | None = None
    employee_count_range: str | None = None
    founded_year: int | None = None
    linkedin_url: str | None = None
    phone: str | None = None
    email: str | None = None
    tags: list[str] = field(default_factory=list)
    # Full original fields preserved for Normalizer canonical merge
    raw_source_data: dict[str, Any] = field(default_factory=dict)
    # Source-level confidence in this record's accuracy (0.0–1.0)
    confidence_score: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "source_record_id": self.source_record_id,
            "company_name": self.company_name,
            "website": self.website,
            "domain": self.domain,
            "description": self.description,
            "industry": self.industry,
            "country": self.country,
            "city": self.city,
            "employee_count_range": self.employee_count_range,
            "founded_year": self.founded_year,
            "linkedin_url": self.linkedin_url,
            "phone": self.phone,
            "email": self.email,
            "tags": self.tags,
            "raw_source_data": self.raw_source_data,
            "confidence_score": self.confidence_score,
        }


@dataclass
class AdapterError:
    """Unified error classification output from adapter.classify_error()."""

    source_id: str
    error_code: AdapterErrorCode
    message: str
    is_retryable: bool
    raw_status_code: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class ParseSearchResult:
    """Output of adapter.parse_search_response()."""

    candidates: list[DiscoveredCandidate]
    next_page_token: str | None = None
    has_more_pages: bool = False
    total_count_hint: int | None = None
    raw_item_count: int = 0


@dataclass
class ParseDetailResult:
    """Output of adapter.parse_detail_response()."""

    candidate: DiscoveredCandidate
    enriched_fields: list[str] = field(default_factory=list)


# ── Base adapter contract ─────────────────────────────────────────────────────


class BaseSourceAdapter(ABC):
    """
    Abstract base for all source adapters.

    Contract rules:
    - Instance is stateless with respect to request state.
      All state is passed via method arguments.
    - No I/O in any method. Adapters are pure transformation units.
    - Capabilities and rate_policy are static declarations.
    """

    # ── Identity / metadata ───────────────────────────────────────────────────

    @property
    @abstractmethod
    def source_metadata(self) -> SourceMetadata:
        """Static descriptor for this source."""
        ...

    @property
    @abstractmethod
    def capabilities(self) -> SourceCapabilities:
        """Declared capabilities used by Orchestrator for source selection."""
        ...

    @property
    @abstractmethod
    def rate_policy(self) -> RatePolicyHint:
        """Rate / concurrency hints for Fetcher and Orchestrator."""
        ...

    # ── Required methods ──────────────────────────────────────────────────────

    @abstractmethod
    def build_search_requests(
        self,
        query: DiscoveryQuery,
        context: AdapterContext,
    ) -> list[FetchRequestSpec]:
        """
        Build one or more FetchRequestSpec from a normalized DiscoveryQuery.
        Must not perform any I/O.
        Returns empty list if source cannot service this query.
        """
        ...

    @abstractmethod
    def parse_search_response(
        self,
        raw: RawResponse,
        query: DiscoveryQuery,
    ) -> ParseSearchResult:
        """
        Parse a RawResponse from Fetcher into ParseSearchResult.
        Must not perform any I/O.
        On unrecoverable parse failure, raise ValueError with description.
        """
        ...

    @abstractmethod
    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        """
        Classify a non-2xx / error RawResponse into AdapterError.
        Provides is_retryable hint — infrastructure makes final retry decision.
        Must not perform any I/O.
        """
        ...

    # ── Optional methods ──────────────────────────────────────────────────────

    def supports_detail_page(self) -> bool:
        """Override to True if adapter supports per-company detail fetching."""
        return False

    def build_detail_request(
        self,
        candidate: DiscoveredCandidate,
        context: AdapterContext,
    ) -> FetchRequestSpec | None:
        """
        Build a FetchRequestSpec for the detail page of a candidate.
        Called only when supports_detail_page() returns True.
        Must not perform any I/O.
        """
        return None

    def parse_detail_response(
        self,
        raw: RawResponse,
        candidate: DiscoveredCandidate,
    ) -> ParseDetailResult:
        """
        Parse detail page response and merge into existing candidate.
        Must not perform any I/O.
        Default: returns candidate unchanged.
        """
        return ParseDetailResult(candidate=candidate)

    def get_next_page_params(
        self,
        query: DiscoveryQuery,
        last_result: ParseSearchResult,
    ) -> DiscoveryQuery | None:
        """
        Compute params for the next pagination page.
        Returns None if no more pages or pagination unsupported.
        """
        return None
