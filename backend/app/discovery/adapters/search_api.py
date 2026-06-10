from __future__ import annotations

import json
from urllib.parse import quote_plus, urlparse

from app.core.config import settings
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
from app.discovery.fetch.text_decode import decode_text_body

_SERPAPI = "https://serpapi.com/search.json"
_SKIP = {
    "google.com",
    "bing.com",
    "yahoo.com",
    "duckduckgo.com",
    "wikipedia.org",
    "youtube.com",
    "reddit.com",
}


@register_adapter("search_api")
class SearchAPIAdapter(BaseSourceAdapter):
    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="search_api",
            name="Search API",
            source_type=SourceType.API,
            homepage="https://serpapi.com/",
            notes="Structured SERP API source returning website/title/snippet.",
        )

    @property
    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            supports_keyword_search=True,
            supports_filter_by_industry=True,
            supports_filter_by_country=True,
            supports_filter_by_size=False,
            supports_pagination=True,
            supports_detail_page=True,
            returns_contact_data=False,
            max_results_per_query=200,
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=15,
            min_delay_between_requests_ms=500,
            max_concurrent_requests=1,
            requires_rotating_proxy=False,
            backoff_strategy=BackoffStrategy.LINEAR,
        )

    def build_search_requests(self, query: DiscoveryQuery, context: AdapterContext) -> list[FetchRequestSpec]:
        page = 0
        if query.page_token:
            try:
                page = max(0, int(query.page_token))
            except ValueError:
                page = 0
        key = settings.SERPAPI_KEY.strip()
        if not key:
            return []
        q = query.query.strip()
        if query.industry:
            q = f"{q} {query.industry}"
        if query.country:
            q = f"{q} {query.country}"
        q = f"{q} official company website"
        start = page * 10
        url = f"{_SERPAPI}?engine=google&q={quote_plus(q)}&api_key={key}&num=10&start={start}"
        return [
            FetchRequestSpec(
                url=url,
                method="GET",
                headers={"User-Agent": "scouts-discovery/1.0", "Accept": "application/json"},
                timeout_seconds=context.timeout_seconds,
                requires_browser_rendering=False,
                metadata={"page": page},
            )
        ]

    def parse_search_response(self, raw: RawResponse, query: DiscoveryQuery) -> ParseSearchResult:
        if raw.status_code != 200:
            return ParseSearchResult(candidates=[], raw_item_count=0)
        payload = json.loads(decode_text_body(raw.body, headers=raw.headers))
        organic = payload.get("organic_results") or []
        candidates: list[DiscoveredCandidate] = []
        seen: set[str] = set()
        for row in organic:
            link = (row.get("link") or "").strip()
            domain = self._domain(link)
            if not domain or domain in seen:
                continue
            if any(domain == d or domain.endswith(f".{d}") for d in _SKIP):
                continue
            seen.add(domain)
            title = (row.get("title") or "").strip()
            snippet = (row.get("snippet") or "").strip()
            candidates.append(
                DiscoveredCandidate(
                    source_id="search_api",
                    source_record_id=domain,
                    company_name=(title.split("|")[0].split("-")[0].strip() or domain.split(".")[0].title())[:200],
                    website=self._root(link),
                    domain=domain,
                    description=(snippet[:1200] if snippet else None),
                    tags=["search_api", "website_first"],
                    raw_source_data={"title": title, "snippet": snippet, "position": row.get("position"), "all": row},
                    confidence_score=0.72,
                )
            )
            if len(candidates) >= query.max_results:
                break
        page = int((raw.metadata or {}).get("page", 0) or 0)
        has_more = len(organic) >= 8 and page + 1 < query.max_pages and len(candidates) < query.max_results
        return ParseSearchResult(
            candidates=candidates,
            next_page_token=str(page + 1) if has_more else None,
            has_more_pages=has_more,
            raw_item_count=len(organic),
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError("search_api", AdapterErrorCode.RATE_LIMITED, "Search API rate-limited", True, code)
        if code in (401, 403):
            return AdapterError("search_api", AdapterErrorCode.AUTH_ERROR, "Search API auth/forbidden", False, code)
        if code >= 500:
            return AdapterError("search_api", AdapterErrorCode.UNKNOWN, f"Search API server error {code}", True, code)
        return AdapterError("search_api", AdapterErrorCode.UNKNOWN, f"Unexpected HTTP {code}", False, code)

    @staticmethod
    def _domain(url: str) -> str | None:
        try:
            host = (urlparse(url).hostname or "").lower().lstrip("www.")
            return host if "." in host else None
        except Exception:
            return None

    @staticmethod
    def _root(url: str) -> str:
        p = urlparse(url)
        return f"{p.scheme}://{p.netloc}" if p.scheme and p.netloc else url

