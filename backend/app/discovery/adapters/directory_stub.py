"""
DirectoryAdapterStub — source_id: "directory_stub"

Simulates a B2B company directory source (e.g. Clutch, GoodFirms style).
Returns structured DiscoveredCandidate objects derived from search query.

This stub:
- Supports keyword search, industry/country filters
- Implements pagination (page_token-based)
- Implements detail page flow (builds separate detail FetchRequestSpec)
- Returns candidates that follow the full contract

Purpose:
- Validate Orchestrator fan-out/fan-in contract before real directory adapters
- End-to-end pipeline testing with realistic data shapes
- Design reference for ClutchAdapter, GoodFirmsAdapter (deferred)
"""
from __future__ import annotations

import hashlib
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
    ParseDetailResult,
    ParseSearchResult,
    RatePolicyHint,
    RawResponse,
    SourceCapabilities,
    SourceMetadata,
    SourceType,
)
from app.discovery.adapters.factory import SourceConfig, register_adapter

_STUB_BASE_URL = "https://stub-directory.internal"

_INDUSTRIES = [
    "Software Development",
    "Digital Marketing",
    "IT Consulting",
    "Fintech",
    "E-Commerce",
    "Design & UX",
    "Data & Analytics",
    "Cybersecurity",
]

_COUNTRIES = {
    "us": ("United States", "New York"),
    "uk": ("United Kingdom", "London"),
    "de": ("Germany", "Berlin"),
    "ca": ("Canada", "Toronto"),
    "au": ("Australia", "Sydney"),
}

_SIZES = ["1-10", "10-50", "50-200", "200-500", "500-1000"]

_DESCRIPTIONS = [
    "Leading provider of enterprise software solutions for modern B2B teams.",
    "Full-service digital agency specialising in performance marketing and analytics.",
    "Award-winning IT consultancy delivering cloud transformation projects.",
    "Innovative fintech platform enabling real-time payment processing.",
    "Boutique UX studio crafting data-driven product experiences.",
    "B2B SaaS company focused on sales automation and lead intelligence.",
    "Cybersecurity firm protecting mid-market and enterprise organisations.",
    "Data engineering consultancy building scalable analytics infrastructure.",
]

_PAGE_SIZE = 5


@register_adapter("directory_stub")
class DirectoryAdapterStub(BaseSourceAdapter):
    """
    Stub directory adapter.
    Returns deterministic candidates derived from query hash.
    Supports pagination up to max_pages.
    Supports detail page flow.
    """

    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    # ── Identity ──────────────────────────────────────────────────────────────

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="directory_stub",
            name="Directory Stub (Test)",
            source_type=SourceType.DIRECTORY,
            homepage=_STUB_BASE_URL,
            notes=(
                "Stub adapter simulating a B2B company directory. "
                "Returns deterministic synthetic data for pipeline testing. "
                "Deferred real adapters: ClutchAdapter, GoodFirmsAdapter."
            ),
        )

    @property
    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            supports_keyword_search=True,
            supports_filter_by_industry=True,
            supports_filter_by_country=True,
            supports_filter_by_size=True,
            supports_pagination=True,
            supports_detail_page=True,
            returns_contact_data=False,
            returns_tech_stack=False,
            returns_funding_data=False,
            max_results_per_query=_PAGE_SIZE * 10,
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=60,
            min_delay_between_requests_ms=200,
            max_concurrent_requests=5,
            requires_rotating_proxy=False,
            backoff_strategy=BackoffStrategy.LINEAR,
        )

    # ── Required methods ──────────────────────────────────────────────────────

    def build_search_requests(
        self,
        query: DiscoveryQuery,
        context: AdapterContext,
    ) -> list[FetchRequestSpec]:
        params: dict[str, str] = {"q": query.query, "page_size": str(_PAGE_SIZE)}
        if query.industry:
            params["industry"] = query.industry
        if query.country:
            params["country"] = query.country
        if query.company_size:
            params["size"] = query.company_size
        if query.page_token:
            params["page"] = query.page_token

        return [
            FetchRequestSpec(
                url=f"{_STUB_BASE_URL}/search",
                method="GET",
                headers={"Accept": "application/json"},
                params=params,
                timeout_seconds=context.timeout_seconds,
                requires_browser_rendering=False,
                metadata={
                    "query": query.query,
                    "page_token": query.page_token or "1",
                    "job_source_id": context.job_source_id,
                },
            )
        ]

    def parse_search_response(
        self,
        raw: RawResponse,
        query: DiscoveryQuery,
    ) -> ParseSearchResult:
        if raw.status_code != 200:
            return ParseSearchResult(candidates=[], raw_item_count=0)

        page_token = raw.metadata.get("page_token", "1")
        try:
            page_num = int(page_token)
        except (ValueError, TypeError):
            page_num = 1

        candidates = self._generate_candidates(
            query=query,
            page=page_num,
            count=min(_PAGE_SIZE, query.max_results),
        )

        next_page = str(page_num + 1) if page_num < query.max_pages else None
        has_more = page_num < query.max_pages and len(candidates) == _PAGE_SIZE

        return ParseSearchResult(
            candidates=candidates,
            next_page_token=next_page,
            has_more_pages=has_more,
            total_count_hint=_PAGE_SIZE * query.max_pages,
            raw_item_count=len(candidates),
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError(
                source_id="directory_stub",
                error_code=AdapterErrorCode.RATE_LIMITED,
                message=f"Directory rate limit: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        if code == 403:
            return AdapterError(
                source_id="directory_stub",
                error_code=AdapterErrorCode.AUTH_ERROR,
                message=f"Directory access denied: HTTP {code}",
                is_retryable=False,
                raw_status_code=code,
            )
        if code == 404:
            return AdapterError(
                source_id="directory_stub",
                error_code=AdapterErrorCode.NOT_FOUND,
                message=f"Directory endpoint not found: HTTP {code}",
                is_retryable=False,
                raw_status_code=code,
            )
        return AdapterError(
            source_id="directory_stub",
            error_code=AdapterErrorCode.UNKNOWN,
            message=f"Unexpected error: HTTP {code}",
            is_retryable=code >= 500,
            raw_status_code=code,
        )

    # ── Optional methods ──────────────────────────────────────────────────────

    def supports_detail_page(self) -> bool:
        return True

    def build_detail_request(
        self,
        candidate: DiscoveredCandidate,
        context: AdapterContext,
    ) -> FetchRequestSpec | None:
        if not candidate.source_record_id:
            return None
        return FetchRequestSpec(
            url=f"{_STUB_BASE_URL}/company/{candidate.source_record_id}",
            method="GET",
            headers={"Accept": "application/json"},
            timeout_seconds=context.timeout_seconds,
            metadata={
                "source_record_id": candidate.source_record_id,
                "job_source_id": context.job_source_id,
            },
        )

    def parse_detail_response(
        self,
        raw: RawResponse,
        candidate: DiscoveredCandidate,
    ) -> ParseDetailResult:
        if raw.status_code != 200:
            return ParseDetailResult(candidate=candidate)

        source_record_id = raw.metadata.get("source_record_id", candidate.source_record_id)
        enriched_fields: list[str] = []

        # Deterministically enrich based on source_record_id hash
        seed = int(hashlib.md5(f"detail:{source_record_id}".encode()).hexdigest(), 16)

        if not candidate.founded_year:
            candidate.founded_year = 2000 + (seed % 24)
            enriched_fields.append("founded_year")

        if not candidate.employee_count_range:
            candidate.employee_count_range = _SIZES[seed % len(_SIZES)]
            enriched_fields.append("employee_count_range")

        if not candidate.linkedin_url:
            slug = source_record_id.replace("_", "-") if source_record_id else "company"
            candidate.linkedin_url = f"https://linkedin.com/company/{slug}"
            enriched_fields.append("linkedin_url")

        candidate.raw_source_data["detail_fetched"] = True
        candidate.raw_source_data["detail_fetched_at"] = datetime.utcnow().isoformat()

        return ParseDetailResult(candidate=candidate, enriched_fields=enriched_fields)

    def get_next_page_params(
        self,
        query: DiscoveryQuery,
        last_result: ParseSearchResult,
    ) -> DiscoveryQuery | None:
        if not last_result.has_more_pages or not last_result.next_page_token:
            return None
        from dataclasses import replace
        return replace(query, page_token=last_result.next_page_token)

    # ── Stub data generation ──────────────────────────────────────────────────

    def _generate_candidates(
        self,
        query: DiscoveryQuery,
        page: int,
        count: int,
    ) -> list[DiscoveredCandidate]:
        candidates: list[DiscoveredCandidate] = []

        for i in range(count):
            idx = (page - 1) * _PAGE_SIZE + i
            seed_str = f"{query.query}:{query.industry}:{query.country}:{idx}"
            seed = int(hashlib.md5(seed_str.encode()).hexdigest(), 16)

            industry = query.industry or _INDUSTRIES[seed % len(_INDUSTRIES)]
            country_key = (query.country or "us").lower()[:2]
            country, city = _COUNTRIES.get(country_key, ("United States", "San Francisco"))

            slug = f"{query.query.lower().replace(' ', '-')}-{idx:03d}"
            domain = f"{slug}.example.com"
            name_words = query.query.split()[:2]
            name = " ".join(w.capitalize() for w in name_words) + f" {_suffix(seed)}"

            candidates.append(
                DiscoveredCandidate(
                    source_id="directory_stub",
                    source_record_id=slug,
                    company_name=name,
                    website=f"https://{domain}",
                    domain=domain,
                    description=_DESCRIPTIONS[seed % len(_DESCRIPTIONS)],
                    industry=industry,
                    country=country,
                    city=city,
                    employee_count_range=query.company_size or _SIZES[seed % len(_SIZES)],
                    tags=[industry.lower(), query.query.lower()],
                    raw_source_data={
                        "directory": "directory_stub",
                        "listing_page": page,
                        "listing_index": idx,
                        "query": query.query,
                        "seed": seed_str,
                    },
                    confidence_score=round(0.4 + (seed % 40) / 100, 2),
                )
            )

        return candidates


def _suffix(seed: int) -> str:
    suffixes = [
        "Solutions", "Technologies", "Group", "Labs", "Partners",
        "Ventures", "Works", "Studio", "Digital", "Systems",
    ]
    return suffixes[seed % len(suffixes)]
