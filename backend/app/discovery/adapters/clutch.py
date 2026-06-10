from __future__ import annotations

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

_BASE = "https://clutch.co"
_CARD_RE = re.compile(r"<li[^>]*provider-row[^>]*>(.*?)</li>", re.IGNORECASE | re.DOTALL)
_LINK_RE = re.compile(r'href=["\'](https?://[^"\']+)["\']', re.IGNORECASE)
_NAME_RE = re.compile(r'<h3[^>]*>.*?<a[^>]*>(.*?)</a>', re.IGNORECASE | re.DOTALL)
_DESC_RE = re.compile(r'<p[^>]*class=["\']provider-description[^"\']*["\'][^>]*>(.*?)</p>', re.IGNORECASE | re.DOTALL)
_LOC_RE = re.compile(r'<span[^>]*locality[^>]*>(.*?)</span>', re.IGNORECASE | re.DOTALL)
_TAG_RE = re.compile(r"<[^>]+>")


@register_adapter("clutch")
class ClutchAdapter(BaseSourceAdapter):
    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="clutch",
            name="Clutch Directory",
            source_type=SourceType.DIRECTORY,
            homepage=_BASE,
            notes="Directory source for company websites + descriptions + location.",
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
            max_results_per_query=300,
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=8,
            min_delay_between_requests_ms=1200,
            max_concurrent_requests=1,
            requires_rotating_proxy=False,
            backoff_strategy=BackoffStrategy.LINEAR,
        )

    def build_search_requests(self, query: DiscoveryQuery, context: AdapterContext) -> list[FetchRequestSpec]:
        page = 1
        if query.page_token:
            try:
                page = max(1, int(query.page_token))
            except ValueError:
                page = 1
        q = query.query.strip()
        if query.industry:
            q = f"{q} {query.industry}"
        if query.country:
            q = f"{q} {query.country}"
        # Use Clutch search endpoint with query string.
        url = f"{_BASE}/search?query={quote_plus(q)}&page={page}"
        return [
            FetchRequestSpec(
                url=url,
                method="GET",
                headers={
                    "User-Agent": "scouts-discovery/1.0",
                    "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
                },
                timeout_seconds=context.timeout_seconds,
                requires_browser_rendering=False,
                metadata={"page": page},
            )
        ]

    def parse_search_response(self, raw: RawResponse, query: DiscoveryQuery) -> ParseSearchResult:
        if raw.status_code != 200:
            return ParseSearchResult(candidates=[], raw_item_count=0)
        html = decode_text_body(raw.body, headers=raw.headers)
        cards = _CARD_RE.findall(html)
        candidates: list[DiscoveredCandidate] = []
        seen: set[str] = set()

        for block in cards:
            name = self._clean(self._first(_NAME_RE, block))
            desc = self._clean(self._first(_DESC_RE, block))
            location = self._clean(self._first(_LOC_RE, block))
            website = self._pick_external_website(block)
            if not website:
                continue
            domain = self._domain(website)
            if not domain or domain in seen:
                continue
            seen.add(domain)
            candidates.append(
                DiscoveredCandidate(
                    source_id="clutch",
                    source_record_id=domain,
                    company_name=(name or domain.split(".")[0].title())[:200],
                    website=self._root(website),
                    domain=domain,
                    description=(desc[:1200] if desc else None),
                    country=(location or None),
                    tags=["directory", "clutch"],
                    raw_source_data={"location": location, "raw_card": block[:2000]},
                    confidence_score=0.77,
                )
            )
            if len(candidates) >= query.max_results:
                break

        page = int((raw.metadata or {}).get("page", 1) or 1)
        has_more = len(cards) >= 8 and page < query.max_pages and len(candidates) < query.max_results
        return ParseSearchResult(
            candidates=candidates,
            next_page_token=str(page + 1) if has_more else None,
            has_more_pages=has_more,
            raw_item_count=len(cards),
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError("clutch", AdapterErrorCode.RATE_LIMITED, "Clutch rate limited", True, code)
        if code in (403, 503):
            return AdapterError("clutch", AdapterErrorCode.BLOCKED, f"Clutch blocked HTTP {code}", True, code)
        if code >= 500:
            return AdapterError("clutch", AdapterErrorCode.UNKNOWN, f"Clutch server error {code}", True, code)
        return AdapterError("clutch", AdapterErrorCode.UNKNOWN, f"Unexpected HTTP {code}", False, code)

    @staticmethod
    def _pick_external_website(block: str) -> str | None:
        links = _LINK_RE.findall(block)
        for link in links:
            host = (urlparse(link).hostname or "").lower()
            if "clutch.co" in host:
                continue
            return link
        return None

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

    @staticmethod
    def _first(pattern: re.Pattern[str], text: str) -> str:
        m = pattern.search(text)
        return m.group(1) if m else ""

    @staticmethod
    def _clean(text: str) -> str:
        return re.sub(r"\s+", " ", _TAG_RE.sub(" ", text or "")).strip()

