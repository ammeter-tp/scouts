from __future__ import annotations

import json
import re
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

_GRAPHQL = "https://api.producthunt.com/v2/api/graphql"
_RSS = "https://www.producthunt.com/feed"
_TAG_RE = re.compile(r"<[^>]+>")


@register_adapter("product_hunt")
class ProductHuntAdapter(BaseSourceAdapter):
    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="product_hunt",
            name="Product Hunt",
            source_type=SourceType.API,
            homepage="https://www.producthunt.com/",
            notes="Product source with website/tagline/category (GraphQL token or RSS fallback).",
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
            max_results_per_query=200,
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=20,
            min_delay_between_requests_ms=400,
            max_concurrent_requests=1,
            requires_rotating_proxy=False,
            backoff_strategy=BackoffStrategy.LINEAR,
        )

    def build_search_requests(
        self,
        query: DiscoveryQuery,
        context: AdapterContext,
    ) -> list[FetchRequestSpec]:
        page = 1
        if query.page_token:
            try:
                page = max(1, int(query.page_token))
            except ValueError:
                page = 1
        token = settings.PRODUCT_HUNT_TOKEN.strip()
        if token:
            gql = (
                "query ScoutsProducts($first:Int!,$after:String){posts(order:VOTES,first:$first,after:$after){"
                "edges{cursor node{name tagline website url topics{edges{node{name}}}} pageInfo{hasNextPage}}}"
            )
            # cursor handling kept simple with page token as offset-ish fallback
            variables = {"first": max(10, min(query.max_results, 40)), "after": None}
            return [
                FetchRequestSpec(
                    url=_GRAPHQL,
                    method="POST",
                    headers={
                        "User-Agent": "scouts-discovery/1.0",
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                        "Accept": "application/json",
                    },
                    body=json.dumps({"query": gql, "variables": variables}),
                    timeout_seconds=context.timeout_seconds,
                    requires_browser_rendering=False,
                    metadata={"page": page, "mode": "graphql", "query_text": query.query},
                )
            ]

        return [
            FetchRequestSpec(
                url=_RSS,
                method="GET",
                headers={
                    "User-Agent": "scouts-discovery/1.0",
                    "Accept": "application/rss+xml, application/xml;q=0.9, */*;q=0.8",
                },
                timeout_seconds=context.timeout_seconds,
                requires_browser_rendering=False,
                metadata={"page": page, "mode": "rss", "query_text": query.query},
            )
        ]

    def parse_search_response(self, raw: RawResponse, query: DiscoveryQuery) -> ParseSearchResult:
        if raw.status_code != 200:
            return ParseSearchResult(candidates=[], raw_item_count=0)
        mode = (raw.metadata or {}).get("mode", "rss")
        text = decode_text_body(raw.body, headers=raw.headers)
        if mode == "graphql":
            return self._parse_graphql(text, query)
        return self._parse_rss(text, query)

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError("product_hunt", AdapterErrorCode.RATE_LIMITED, "Product Hunt rate limit", True, code)
        if code in (401, 403):
            return AdapterError("product_hunt", AdapterErrorCode.AUTH_ERROR, "Product Hunt auth/forbidden", False, code)
        if code >= 500:
            return AdapterError("product_hunt", AdapterErrorCode.UNKNOWN, f"Product Hunt server error {code}", True, code)
        return AdapterError("product_hunt", AdapterErrorCode.UNKNOWN, f"Unexpected HTTP {code}", False, code)

    def _parse_graphql(self, text: str, query: DiscoveryQuery) -> ParseSearchResult:
        payload = json.loads(text)
        edges = (((payload.get("data") or {}).get("posts") or {}).get("edges") or [])
        q = (query.query or "").lower().strip()
        candidates: list[DiscoveredCandidate] = []
        seen: set[str] = set()
        for edge in edges:
            node = edge.get("node") or {}
            website = (node.get("website") or "").strip()
            if not website:
                continue
            domain = self._domain(website)
            if not domain or domain in seen:
                continue
            name = (node.get("name") or "").strip()
            tagline = (node.get("tagline") or "").strip()
            topics = [((t.get("node") or {}).get("name") or "").strip() for t in ((node.get("topics") or {}).get("edges") or [])]
            combined = f"{name} {tagline} {' '.join(topics)}".lower()
            if q and not any(tok in combined for tok in q.split() if len(tok) > 2):
                continue
            seen.add(domain)
            candidates.append(
                DiscoveredCandidate(
                    source_id="product_hunt",
                    source_record_id=domain,
                    company_name=name or domain.split(".")[0].title(),
                    website=self._root(website),
                    domain=domain,
                    description=tagline or None,
                    tags=[t.lower() for t in topics if t][:8] + ["product_hunt"],
                    raw_source_data={"product_hunt": node},
                    confidence_score=0.7,
                )
            )
            if len(candidates) >= query.max_results:
                break
        return ParseSearchResult(candidates=candidates, raw_item_count=len(edges), has_more_pages=False)

    def _parse_rss(self, text: str, query: DiscoveryQuery) -> ParseSearchResult:
        # Fallback mode: parse items; website may be product page, still useful for enrichment handoff.
        items = re.findall(r"<item>(.*?)</item>", text, flags=re.IGNORECASE | re.DOTALL)
        q = (query.query or "").lower().strip()
        candidates: list[DiscoveredCandidate] = []
        seen: set[str] = set()
        for block in items:
            title = self._first(block, r"<title>(.*?)</title>")
            link = self._first(block, r"<link>(.*?)</link>")
            desc = self._strip(self._first(block, r"<description>(.*?)</description>"))
            if not link:
                continue
            domain = self._domain(link)
            if not domain or domain in seen:
                continue
            combined = f"{title} {desc}".lower()
            if q and not any(tok in combined for tok in q.split() if len(tok) > 2):
                continue
            seen.add(domain)
            candidates.append(
                DiscoveredCandidate(
                    source_id="product_hunt",
                    source_record_id=domain,
                    company_name=(title or domain.split(".")[0].title())[:200],
                    website=self._root(link),
                    domain=domain,
                    description=(desc[:1000] if desc else None),
                    tags=["product_hunt", "rss_fallback"],
                    raw_source_data={"rss_title": title, "rss_link": link},
                    confidence_score=0.55,
                )
            )
            if len(candidates) >= query.max_results:
                break
        return ParseSearchResult(candidates=candidates, raw_item_count=len(items), has_more_pages=False)

    @staticmethod
    def _domain(url: str) -> str | None:
        try:
            host = (urlparse(url).hostname or "").lower().lstrip("www.")
            return host if "." in host else None
        except Exception:
            return None

    @staticmethod
    def _root(url: str) -> str:
        parsed = urlparse(url)
        return f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme and parsed.netloc else url

    @staticmethod
    def _first(text: str, pattern: str) -> str:
        m = re.search(pattern, text, flags=re.IGNORECASE | re.DOTALL)
        return (m.group(1).strip() if m else "")

    @staticmethod
    def _strip(text: str) -> str:
        return _TAG_RE.sub(" ", text or "").replace("&amp;", "&").strip()

