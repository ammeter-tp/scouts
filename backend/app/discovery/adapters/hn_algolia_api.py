"""
Hacker News Algolia discovery adapter — source_id: "hn_algolia_api".

Public, unauthenticated API used as a reliable website-bearing discovery source.
It returns story URLs and text snippets that can be normalized into company
candidates and further enriched via website crawling.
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

_API_BASE = "https://hn.algolia.com/api/v1/search"
_TITLE_SPLIT = re.compile(r"\s+[|\-–—:]\s+")
_SKIP_DOMAINS = {
    "news.ycombinator.com",
    "github.com",
    "www.github.com",
    "reddit.com",
    "www.reddit.com",
    "wikipedia.org",
    "www.wikipedia.org",
    "x.com",
    "twitter.com",
    "linkedin.com",
}


@register_adapter("hn_algolia_api")
class HnAlgoliaApiAdapter(BaseSourceAdapter):
    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="hn_algolia_api",
            name="HN Algolia API",
            source_type=SourceType.API,
            homepage="https://hn.algolia.com/",
            notes="Public API source for website-bearing startup/company candidates.",
        )

    @property
    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            supports_keyword_search=True,
            supports_filter_by_industry=True,
            supports_filter_by_country=False,
            supports_filter_by_size=False,
            supports_pagination=True,
            supports_detail_page=True,
            returns_contact_data=False,
            max_results_per_query=500,
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=30,
            min_delay_between_requests_ms=250,
            max_concurrent_requests=2,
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

        q = query.query.strip()
        if query.industry:
            q = f"{q} {query.industry}"
        if query.country:
            q = f"{q} {query.country}"
        hits = max(10, min(query.max_results, 50))
        url = (
            f"{_API_BASE}?query={quote_plus(q)}"
            f"&tags=story&hitsPerPage={hits}&page={page}"
        )
        return [
            FetchRequestSpec(
                url=url,
                method="GET",
                headers={
                    "User-Agent": "scouts-discovery/1.0",
                    "Accept": "application/json",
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
        hits = payload.get("hits") or []
        candidates: list[DiscoveredCandidate] = []
        seen_domains: set[str] = set()

        for hit in hits:
            link = (hit.get("url") or "").strip()
            if not link:
                continue
            domain = self._domain_of(link)
            if not domain or domain in seen_domains:
                continue
            seen_domains.add(domain)

            title = (hit.get("title") or hit.get("story_title") or "").strip()
            story_text = (hit.get("story_text") or "").strip()
            points = int(hit.get("points") or 0)
            confidence = 0.5 + min(0.35, points / 500.0)

            candidates.append(
                DiscoveredCandidate(
                    source_id="hn_algolia_api",
                    source_record_id=str(hit.get("objectID") or domain),
                    company_name=self._company_name(title, domain),
                    website=self._normalize_website(link),
                    domain=domain,
                    description=(story_text[:1200] or title[:500] or None),
                    tags=["hn", "website_first"],
                    raw_source_data={
                        "hn_object_id": hit.get("objectID"),
                        "hn_points": points,
                        "hn_num_comments": hit.get("num_comments"),
                        "hn_created_at": hit.get("created_at"),
                        "hn_author": hit.get("author"),
                        "hn_title": title,
                        "hn_url": link,
                    },
                    confidence_score=round(confidence, 3),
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
        total_pages = int(payload.get("nbPages") or 0)
        has_more = page + 1 < total_pages and page + 1 < query.max_pages
        return ParseSearchResult(
            candidates=candidates,
            next_page_token=str(page + 1) if has_more else None,
            has_more_pages=has_more,
            total_count_hint=int(payload.get("nbHits") or 0),
            raw_item_count=len(hits),
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError(
                source_id="hn_algolia_api",
                error_code=AdapterErrorCode.RATE_LIMITED,
                message="HN Algolia API rate limited request",
                is_retryable=True,
                raw_status_code=code,
            )
        if code in (403, 503):
            return AdapterError(
                source_id="hn_algolia_api",
                error_code=AdapterErrorCode.BLOCKED,
                message=f"HN Algolia API blocked request: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        if code >= 500:
            return AdapterError(
                source_id="hn_algolia_api",
                error_code=AdapterErrorCode.UNKNOWN,
                message=f"HN Algolia API server error: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        return AdapterError(
            source_id="hn_algolia_api",
            error_code=AdapterErrorCode.UNKNOWN,
            message=f"Unexpected HTTP status: {code}",
            is_retryable=False,
            raw_status_code=code,
        )

    @staticmethod
    def _normalize_website(url: str) -> str:
        parsed = urlparse(url)
        return f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme and parsed.netloc else url

    @staticmethod
    def _domain_of(url: str) -> str | None:
        try:
            host = (urlparse(url).hostname or "").lower().lstrip("www.")
            if not host or "." not in host:
                return None
            if any(host == d or host.endswith(f".{d}") for d in _SKIP_DOMAINS):
                return None
            return host
        except Exception:
            return None

    @staticmethod
    def _company_name(title: str, domain: str) -> str:
        if title:
            left = _TITLE_SPLIT.split(title.strip())[0].strip()
            if left:
                return left[:200]
        return domain.split(".")[0].replace("-", " ").title()[:200]

