"""
GitHub organization discovery adapter — source_id: "duckduckgo_web".

Kept under the same source_id for backward compatibility with existing
discovery requests/tests. Uses GitHub's public Search API to return real org
profiles that can be converted into leads.
"""
from __future__ import annotations

import json
import re
from urllib.parse import quote_plus, urlparse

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

_BASE = "https://api.github.com/search/users"
_SKIP_DOMAINS = {
    "github.com",
    "api.github.com",
}


@register_adapter("duckduckgo_web")
class DuckDuckGoWebAdapter(BaseSourceAdapter):
    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="duckduckgo_web",
            name="GitHub Organization Search",
            source_type=SourceType.SEARCH_ENGINE,
            homepage="https://github.com/",
            notes="Public API-based source used for real lead acquisition.",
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
            max_results_per_query=100,
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=8,
            min_delay_between_requests_ms=1000,
            max_concurrent_requests=1,
            requires_rotating_proxy=False,
            backoff_strategy=BackoffStrategy.LINEAR,
        )

    def build_search_requests(
        self,
        query: DiscoveryQuery,
        context: AdapterContext,
    ) -> list[FetchRequestSpec]:
        page = 0
        if query.page_token:
            try:
                page = max(0, int(query.page_token))
            except ValueError:
                page = 0
        q = query.query
        if query.country:
            q = f"{q} location:{query.country}"
        if query.industry:
            q = f"{q} {query.industry}"
        per_page = max(5, min(query.max_results, 50))
        page_num = page + 1
        url = (
            f"{_BASE}?q={quote_plus(q)}+type:org"
            f"&per_page={per_page}&page={page_num}"
        )
        return [
            FetchRequestSpec(
                url=url,
                method="GET",
                headers={
                    "User-Agent": "scouts-discovery/1.0",
                    "Accept": "application/vnd.github+json",
                },
                timeout_seconds=context.timeout_seconds,
                requires_browser_rendering=False,
                metadata={"page": page},
            )
        ]

    def parse_search_response(
        self,
        raw: RawResponse,
        query: DiscoveryQuery,
    ) -> ParseSearchResult:
        if raw.status_code != 200:
            return ParseSearchResult(candidates=[], raw_item_count=0)
        payload = json.loads(decode_text_body(raw.body, headers=raw.headers))
        items = payload.get("items") or []
        candidates: list[DiscoveredCandidate] = []
        seen_domains: set[str] = set()

        for row in items:
            profile_url = row.get("html_url")
            login = (row.get("login") or "").strip()
            if not profile_url or not login:
                continue
            org_domain = self._domain_of(profile_url)
            if not org_domain or org_domain in seen_domains:
                continue
            seen_domains.add(org_domain)
            record_id = str(row.get("id") or login)
            company_name = login.replace("-", " ").replace("_", " ").title()
            candidates.append(
                DiscoveredCandidate(
                    source_id="duckduckgo_web",
                    source_record_id=record_id,
                    company_name=company_name[:200],
                    website=profile_url,
                    domain=org_domain,
                    description=f"GitHub organization lead for query: {query.query}",
                    tags=["github_org"],
                    raw_source_data=row,
                    confidence_score=0.55,
                )
            )
            if len(candidates) >= query.max_results:
                break

        metadata = raw.metadata if isinstance(raw.metadata, dict) else {}
        if isinstance(raw.metadata, str):
            try:
                metadata = json.loads(raw.metadata)
            except Exception:
                metadata = {}
        page = int(metadata.get("page", 0) or 0)
        has_more = len(items) > 0 and page + 1 < query.max_pages
        return ParseSearchResult(
            candidates=candidates,
            next_page_token=str(page + 1) if has_more else None,
            has_more_pages=has_more,
            total_count_hint=None,
            raw_item_count=len(items),
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError(source_id="duckduckgo_web", error_code=AdapterErrorCode.RATE_LIMITED, message="GitHub API rate limited request", is_retryable=True, raw_status_code=code)
        if code in (403, 503):
            return AdapterError(
                source_id="duckduckgo_web",
                error_code=AdapterErrorCode.BLOCKED,
                message=f"GitHub API blocked request: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        if code >= 500:
            return AdapterError(
                source_id="duckduckgo_web",
                error_code=AdapterErrorCode.UNKNOWN,
                message=f"Search engine server error: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        return AdapterError(
            source_id="duckduckgo_web",
            error_code=AdapterErrorCode.UNKNOWN,
            message=f"Unexpected HTTP status: {code}",
            is_retryable=False,
            raw_status_code=code,
        )

    @staticmethod
    def _domain_of(url: str) -> str | None:
        try:
            host = urlparse(url).hostname or ""
            host = host.lower().lstrip("www.")
            if host in _SKIP_DOMAINS:
                path = urlparse(url).path.strip("/")
                if path:
                    token = re.split(r"[/?#]", path)[0]
                    token = token.replace("-", " ").replace("_", " ").strip()
                    if token:
                        return f"github:{token.lower().replace(' ', '-')}"
            return host if "." in host else None
        except Exception:
            return None
