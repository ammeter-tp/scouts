"""
DatasetAdapterStub — source_id: "dataset_stub"

Simulates ingestion from a static dataset (CSV/JSON export).

This adapter:
- Returns candidates from a built-in fixture dataset
- Does NOT make any network requests (body is ignored)
- Supports keyword filtering against fixture data
- Used for end-to-end pipeline testing without external I/O

The FetchRequestSpec produced by this adapter uses a local "dataset://" URL scheme.
Fetcher must recognize this scheme and return the fixture bytes as a RawResponse.
In tests, RawResponse can be constructed manually with fixture bytes.

Purpose:
- Complete end-to-end smoke test: DatasetAdapterStub → Orchestrator → Normalizer
- Design reference for real dataset ingestion (CSV/S3/BigQuery — deferred)
"""
from __future__ import annotations

import json
from datetime import datetime

from app.discovery.adapters.base import (
    AdapterContext,
    AdapterError,
    AdapterErrorCode,
    BackoffStrategy,
    BaseSourceAdapter,
    DiscoveredCandidate,
    DiscoveryQuery,
    FetchRequestSpec,
    ParseSearchResult,
    RatePolicyHint,
    RawResponse,
    SourceCapabilities,
    SourceMetadata,
    SourceType,
)
from app.discovery.adapters.factory import SourceConfig, register_adapter

# Built-in fixture dataset — representative B2B companies across industries/countries
_FIXTURE_DATASET: list[dict] = [
    {
        "id": "ds-001",
        "name": "Acme SaaS Inc",
        "domain": "acme-saas.com",
        "website": "https://acme-saas.com",
        "description": "Enterprise SaaS platform for sales automation.",
        "industry": "Software Development",
        "country": "United States",
        "city": "San Francisco",
        "employee_count_range": "50-200",
        "founded_year": 2015,
        "linkedin_url": "https://linkedin.com/company/acme-saas",
        "email": "hello@acme-saas.com",
        "tags": ["saas", "sales", "crm"],
    },
    {
        "id": "ds-002",
        "name": "Meridian Digital",
        "domain": "meridian.digital",
        "website": "https://meridian.digital",
        "description": "Full-service digital agency. Performance marketing at scale.",
        "industry": "Digital Marketing",
        "country": "United Kingdom",
        "city": "London",
        "employee_count_range": "10-50",
        "founded_year": 2018,
        "linkedin_url": "https://linkedin.com/company/meridian-digital",
        "email": "contact@meridian.digital",
        "tags": ["marketing", "seo", "ppc", "agency"],
    },
    {
        "id": "ds-003",
        "name": "BlueStack Consulting",
        "domain": "bluestack.io",
        "website": "https://bluestack.io",
        "description": "Cloud transformation and DevOps consulting for enterprises.",
        "industry": "IT Consulting",
        "country": "Germany",
        "city": "Berlin",
        "employee_count_range": "50-200",
        "founded_year": 2012,
        "linkedin_url": "https://linkedin.com/company/bluestack-consulting",
        "email": "info@bluestack.io",
        "tags": ["cloud", "devops", "consulting"],
    },
    {
        "id": "ds-004",
        "name": "Vantage Fintech",
        "domain": "vantage-fintech.com",
        "website": "https://vantage-fintech.com",
        "description": "Real-time payment infrastructure for B2B commerce.",
        "industry": "Fintech",
        "country": "United States",
        "city": "New York",
        "employee_count_range": "200-500",
        "founded_year": 2017,
        "linkedin_url": "https://linkedin.com/company/vantage-fintech",
        "tags": ["fintech", "payments", "b2b"],
    },
    {
        "id": "ds-005",
        "name": "Pixel Craft Studio",
        "domain": "pixelcraft.studio",
        "website": "https://pixelcraft.studio",
        "description": "UX/UI design studio building data-driven product experiences.",
        "industry": "Design & UX",
        "country": "Canada",
        "city": "Toronto",
        "employee_count_range": "10-50",
        "founded_year": 2020,
        "linkedin_url": "https://linkedin.com/company/pixel-craft-studio",
        "email": "hello@pixelcraft.studio",
        "tags": ["ux", "ui", "design", "product"],
    },
    {
        "id": "ds-006",
        "name": "DataLens Analytics",
        "domain": "datalens.ai",
        "website": "https://datalens.ai",
        "description": "Business intelligence and data engineering for growing companies.",
        "industry": "Data & Analytics",
        "country": "United States",
        "city": "Austin",
        "employee_count_range": "10-50",
        "founded_year": 2019,
        "linkedin_url": "https://linkedin.com/company/datalens-analytics",
        "email": "hello@datalens.ai",
        "tags": ["data", "analytics", "bi", "engineering"],
    },
    {
        "id": "ds-007",
        "name": "Shieldwall Security",
        "domain": "shieldwall.security",
        "website": "https://shieldwall.security",
        "description": "Managed security services and threat intelligence for enterprises.",
        "industry": "Cybersecurity",
        "country": "United Kingdom",
        "city": "Manchester",
        "employee_count_range": "50-200",
        "founded_year": 2014,
        "linkedin_url": "https://linkedin.com/company/shieldwall-security",
        "tags": ["security", "cybersecurity", "mdr", "siem"],
    },
    {
        "id": "ds-008",
        "name": "TrelloMart Commerce",
        "domain": "trellomart.com",
        "website": "https://trellomart.com",
        "description": "B2B e-commerce platform with integrated procurement workflows.",
        "industry": "E-Commerce",
        "country": "Australia",
        "city": "Sydney",
        "employee_count_range": "50-200",
        "founded_year": 2016,
        "linkedin_url": "https://linkedin.com/company/trellomart",
        "email": "contact@trellomart.com",
        "tags": ["ecommerce", "procurement", "b2b"],
    },
]


@register_adapter("dataset_stub")
class DatasetAdapterStub(BaseSourceAdapter):
    """
    Static dataset adapter stub.
    Returns filtered candidates from built-in fixture.
    No network I/O required — body bytes from RawResponse are not used.
    """

    def __init__(self, config: SourceConfig) -> None:
        self._config = config
        # Allow overriding fixture path for tests
        self._fixture_path: str | None = config.get("fixture_path")

    # ── Identity ──────────────────────────────────────────────────────────────

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="dataset_stub",
            name="Static Dataset Stub (Test)",
            source_type=SourceType.DATASET,
            notes=(
                "Reads from built-in fixture dataset. "
                "No external I/O. Used for end-to-end pipeline smoke tests. "
                "Real dataset adapters (CSV/S3/BigQuery) are deferred."
            ),
        )

    @property
    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            supports_keyword_search=True,
            supports_filter_by_industry=True,
            supports_filter_by_country=True,
            supports_filter_by_size=False,
            supports_pagination=False,
            supports_detail_page=False,
            returns_contact_data=True,
            returns_tech_stack=False,
            returns_funding_data=False,
            max_results_per_query=len(_FIXTURE_DATASET),
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=None,       # no real HTTP — no rate limit
            min_delay_between_requests_ms=0,
            max_concurrent_requests=10,
            requires_rotating_proxy=False,
            backoff_strategy=BackoffStrategy.NONE,
        )

    # ── Required methods ──────────────────────────────────────────────────────

    def build_search_requests(
        self,
        query: DiscoveryQuery,
        context: AdapterContext,
    ) -> list[FetchRequestSpec]:
        """
        Returns a single FetchRequestSpec with dataset:// URL scheme.
        Fetcher must handle dataset:// by returning fixture bytes.
        In tests: construct RawResponse with fixture bytes directly.
        """
        fixture_data = {
            "query": query.query,
            "industry": query.industry,
            "country": query.country,
            "max_results": query.max_results,
        }

        return [
            FetchRequestSpec(
                url=f"dataset://stub/search?q={query.query}",
                method="GET",
                headers={},
                timeout_seconds=5,
                requires_browser_rendering=False,
                metadata={
                    "dataset_source": "built_in_fixture",
                    "query_params": fixture_data,
                    "job_source_id": context.job_source_id,
                },
            )
        ]

    def parse_search_response(
        self,
        raw: RawResponse,
        query: DiscoveryQuery,
    ) -> ParseSearchResult:
        """
        Parse fixture data.
        If body is non-empty JSON array, use it as the dataset.
        Otherwise, use built-in fixture.
        Applies query.query, industry, country keyword filtering.
        """
        dataset = self._load_dataset(raw.body)
        filtered = self._filter(dataset, query)
        limited = filtered[: query.max_results]

        candidates = [self._to_candidate(row) for row in limited]

        return ParseSearchResult(
            candidates=candidates,
            has_more_pages=False,
            total_count_hint=len(filtered),
            raw_item_count=len(candidates),
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        # Dataset adapter should never receive a real HTTP error
        return AdapterError(
            source_id="dataset_stub",
            error_code=AdapterErrorCode.UNKNOWN,
            message=f"Unexpected error from dataset adapter: HTTP {raw_error.status_code}",
            is_retryable=False,
            raw_status_code=raw_error.status_code,
        )

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _load_dataset(self, body: bytes) -> list[dict]:
        if body and len(body) > 2:
            try:
                parsed = json.loads(body.decode("utf-8"))
                if isinstance(parsed, list) and parsed:
                    return parsed
            except (json.JSONDecodeError, UnicodeDecodeError):
                pass
        return list(_FIXTURE_DATASET)

    @staticmethod
    def _filter(dataset: list[dict], query: DiscoveryQuery) -> list[dict]:
        result = []
        q_lower = query.query.lower()
        for row in dataset:
            text_fields = " ".join(
                str(row.get(f, "")).lower()
                for f in ("name", "description", "industry", "tags", "country", "city")
            )
            if q_lower and q_lower not in text_fields:
                # Lenient: include if any word from query matches
                if not any(word in text_fields for word in q_lower.split() if len(word) > 2):
                    continue
            if query.industry:
                row_industry = str(row.get("industry", "")).lower()
                if query.industry.lower() not in row_industry:
                    continue
            if query.country:
                row_country = str(row.get("country", "")).lower()
                if query.country.lower() not in row_country:
                    continue
            result.append(row)
        return result

    @staticmethod
    def _to_candidate(row: dict) -> DiscoveredCandidate:
        tags = row.get("tags", [])
        if isinstance(tags, str):
            tags = [t.strip() for t in tags.split(",") if t.strip()]

        return DiscoveredCandidate(
            source_id="dataset_stub",
            source_record_id=row.get("id"),
            company_name=row.get("name"),
            website=row.get("website"),
            domain=row.get("domain"),
            description=row.get("description"),
            industry=row.get("industry"),
            country=row.get("country"),
            city=row.get("city"),
            employee_count_range=row.get("employee_count_range"),
            founded_year=row.get("founded_year"),
            linkedin_url=row.get("linkedin_url"),
            phone=row.get("phone"),
            email=row.get("email"),
            tags=tags,
            raw_source_data={
                "fixture_row": row,
                "ingested_at": datetime.utcnow().isoformat(),
            },
            confidence_score=0.85,  # fixture data is high-confidence
        )
