"""
Website-first discovery adapter — source_id: "bing_rss_web".

Uses Bing's RSS search feed (`format=rss`) for deterministic parsing and
lower anti-bot fragility than HTML SERP scraping.
"""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET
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

_BING_RSS_URL = "https://www.bing.com/search?format=rss&q="
_TITLE_SPLIT = re.compile(r"\s+[|\-–—]\s+")
_LOCATION_HINT = re.compile(
    r"\b("
    r"germany|deutschland|berlin|munich|hamburg|frankfurt|cologne|"
    r"france|paris|spain|madrid|italy|milan|netherlands|amsterdam|"
    r"united\s+kingdom|uk|london|ireland|dublin|poland|warsaw|"
    r"usa|united\s+states|new\s+york|san\s+francisco|canada|toronto|"
    r"australia|sydney|singapore|india|bangalore"
    r")\b",
    re.IGNORECASE,
)
_SOCIAL_DOMAINS = {
    "linkedin.com",
    "facebook.com",
    "instagram.com",
    "x.com",
    "twitter.com",
    "youtube.com",
}
_SKIP_DOMAINS = {
    "zhihu.com",
    "www.zhihu.com",
    "baidu.com",
    "zhidao.baidu.com",
    "wikipedia.org",
    "wikidata.org",
    "reddit.com",
    "quora.com",
    "medium.com",
    "youtube.com",
    "pinterest.com",
    "amazon.com",
    "github.com",
    "stackoverflow.com",
    "ycombinator.com",
}


@register_adapter("bing_rss_web")
class BingRssWebAdapter(BaseSourceAdapter):
    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="bing_rss_web",
            name="Bing RSS Website Discovery",
            source_type=SourceType.SEARCH_ENGINE,
            homepage="https://www.bing.com/",
            notes="Website-first source using Bing RSS feed and snippets.",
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
            requests_per_minute=12,
            min_delay_between_requests_ms=900,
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
        q = query.query.strip()
        if query.industry:
            q = f"{q} {query.industry}"
        if query.country:
            q = f"{q} {query.country}"
        q = f"{q} company official website -site:google.com -site:wikipedia.org -site:youtube.com"
        offset = page * 10
        url = f"{_BING_RSS_URL}{quote_plus(q)}&first={offset}&setlang=en-US&cc=de"
        return [
            FetchRequestSpec(
                url=url,
                method="GET",
                headers={
                    "User-Agent": "scouts-discovery/1.0",
                    "Accept": "application/rss+xml, application/xml;q=0.9, */*;q=0.8",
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

        body = decode_text_body(raw.body, headers=raw.headers)
        items = self._parse_rss_items(body)
        candidates: list[DiscoveredCandidate] = []
        seen_domains: set[str] = set()
        max_n = max(5, min(query.max_results, 50))

        for item in items:
            link = item.get("link") or ""
            title = (item.get("title") or "").strip()
            description = (item.get("description") or "").strip()
            domain = self._domain_of(link)
            if not domain or domain in seen_domains:
                continue
            seen_domains.add(domain)

            company_name = self._company_name_from_title(title, domain)
            location = self._extract_location_hint(title, description)
            raw_data = {
                "serp_title": title,
                "serp_description": description,
                "serp_link": link,
            }

            candidates.append(
                DiscoveredCandidate(
                    source_id="bing_rss_web",
                    source_record_id=domain,
                    company_name=company_name,
                    website=self._normalize_website(link),
                    domain=domain,
                    description=description[:1200] if description else None,
                    country=location,
                    tags=["serp", "website_first"],
                    raw_source_data=raw_data,
                    confidence_score=0.68,
                )
            )
            if len(candidates) >= max_n:
                break

        page = 0
        if isinstance(raw.metadata, dict):
            page = int(raw.metadata.get("page", 0) or 0)
        has_more = len(items) >= 8 and page + 1 < query.max_pages and len(candidates) < query.max_results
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
            return AdapterError(
                source_id="bing_rss_web",
                error_code=AdapterErrorCode.RATE_LIMITED,
                message="Bing RSS rate limited request",
                is_retryable=True,
                raw_status_code=code,
            )
        if code in (403, 407, 503):
            return AdapterError(
                source_id="bing_rss_web",
                error_code=AdapterErrorCode.BLOCKED,
                message=f"Bing RSS blocked request: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        if code >= 500:
            return AdapterError(
                source_id="bing_rss_web",
                error_code=AdapterErrorCode.UNKNOWN,
                message=f"Bing RSS server error: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        return AdapterError(
            source_id="bing_rss_web",
            error_code=AdapterErrorCode.UNKNOWN,
            message=f"Unexpected HTTP status: {code}",
            is_retryable=False,
            raw_status_code=code,
        )

    @staticmethod
    def _normalize_website(url: str) -> str:
        parsed = urlparse(url)
        if not parsed.scheme:
            return f"https://{url}"
        return f"{parsed.scheme}://{parsed.netloc}"

    @staticmethod
    def _parse_rss_items(xml_text: str) -> list[dict[str, str]]:
        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError:
            return []

        items: list[dict[str, str]] = []
        for item in root.findall("./channel/item"):
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            description = (item.findtext("description") or "").strip()
            if link:
                items.append(
                    {
                        "title": title,
                        "link": link,
                        "description": description,
                    }
                )
        return items

    @staticmethod
    def _domain_of(url: str) -> str | None:
        try:
            host = (urlparse(url).hostname or "").lower().lstrip("www.")
            if not host or "." not in host:
                return None
            if host.startswith("google.") or ".google." in host:
                return None
            if any(host == d or host.endswith(f".{d}") for d in _SKIP_DOMAINS):
                return None
            if any(host == d or host.endswith(f".{d}") for d in _SOCIAL_DOMAINS):
                return None
            return host
        except Exception:
            return None

    @staticmethod
    def _company_name_from_title(title: str, domain: str) -> str:
        if title:
            base = _TITLE_SPLIT.split(title.strip())[0].strip()
            if base:
                return base[:200]
        return domain.split(".")[0].replace("-", " ").title()[:200]

    @staticmethod
    def _extract_location_hint(title: str, description: str) -> str | None:
        haystack = f"{title} {description}".lower()
        match = _LOCATION_HINT.search(haystack)
        if not match:
            return None
        return match.group(1).strip().title()

