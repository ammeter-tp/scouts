"""
WebsiteAdapter — source_id: "website"

Builds fetch requests for a corporate website (homepage + /about + /contact).
Parses HTML to extract company signals: name, description, social links,
contact data, Open Graph metadata.

Adapter does NOT perform HTTP requests — it only constructs FetchRequestSpec
objects and parses RawResponse bytes returned by Fetcher.

Input requirement:
    query.source_specific["url"] must contain the target website URL.
"""
from __future__ import annotations

import re
from urllib.parse import urljoin, urlparse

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

_BOT_UA = "Mozilla/5.0 (compatible; ScoutsBot/1.0; +https://scouts.io/bot)"

_SUBPAGES = [
    ("homepage", ""),
    ("about", "/about"),
    ("contact", "/contact"),
]

# Common non-business emails to skip during extraction
_EMAIL_SKIP_PATTERNS = re.compile(
    r"(noreply|no-reply|example|test@|@example\.|@test\.)", re.IGNORECASE
)


@register_adapter("website")
class WebsiteAdapter(BaseSourceAdapter):
    """
    Fetches and parses corporate website pages for company signals.
    Supports detail page flow (homepage → structured candidate).
    Does NOT perform keyword/directory search — requires explicit URL input.
    """

    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    # ── Identity ──────────────────────────────────────────────────────────────

    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="website",
            name="Company Website",
            source_type=SourceType.WEBSITE,
            notes=(
                "Fetches and parses corporate website pages (homepage, /about, /contact). "
                "Requires explicit URL in source_specific['url']. "
                "No directory search capability."
            ),
        )

    @property
    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            supports_keyword_search=False,
            supports_filter_by_industry=False,
            supports_filter_by_country=False,
            supports_filter_by_size=False,
            supports_pagination=False,
            supports_detail_page=True,
            returns_contact_data=True,
            returns_tech_stack=False,
            returns_funding_data=False,
            max_results_per_query=3,     # homepage + /about + /contact
            requires_authentication=False,
            requires_browser_rendering=self._config.get("use_browser", False),
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=self._config.get("requests_per_minute", 20),
            min_delay_between_requests_ms=self._config.get("delay_ms", 1500),
            max_concurrent_requests=self._config.get("max_concurrent", 3),
            requires_rotating_proxy=self._config.get("use_proxy", False),
            backoff_strategy=BackoffStrategy.LINEAR,
        )

    # ── Required methods ──────────────────────────────────────────────────────

    def build_search_requests(
        self,
        query: DiscoveryQuery,
        context: AdapterContext,
    ) -> list[FetchRequestSpec]:
        """
        Build requests for homepage + key subpages of a known website URL.
        Returns empty list if no URL is provided in source_specific.
        """
        base_url = query.source_specific.get("url", "").strip().rstrip("/")
        if not base_url:
            return []

        use_browser = self._config.get("use_browser", False)
        requests: list[FetchRequestSpec] = []

        for page_type, path in _SUBPAGES:
            url = base_url if path == "" else urljoin(base_url + "/", path.lstrip("/"))
            requests.append(
                FetchRequestSpec(
                    url=url,
                    method="GET",
                    headers={
                        "User-Agent": _BOT_UA,
                        "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
                        "Accept-Language": "en-US,en;q=0.9",
                        "Accept-Encoding": "gzip, deflate",
                        "Cache-Control": "no-cache",
                    },
                    timeout_seconds=context.timeout_seconds,
                    requires_browser_rendering=use_browser,
                    metadata={
                        "page_type": page_type,
                        "base_url": base_url,
                        "job_source_id": context.job_source_id,
                    },
                )
            )

        return requests

    def parse_search_response(
        self,
        raw: RawResponse,
        query: DiscoveryQuery,
    ) -> ParseSearchResult:
        if raw.status_code != 200:
            return ParseSearchResult(candidates=[], raw_item_count=0)

        page_type = raw.metadata.get("page_type", "homepage")
        base_url = raw.metadata.get("base_url", raw.source_url)

        candidate = self._extract_candidate(raw.body, base_url, raw.source_url, page_type)
        candidates = [candidate] if candidate else []

        return ParseSearchResult(
            candidates=candidates,
            has_more_pages=False,
            raw_item_count=1,
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError(
                source_id="website",
                error_code=AdapterErrorCode.RATE_LIMITED,
                message=f"Rate limited by target server: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        if code == 403:
            return AdapterError(
                source_id="website",
                error_code=AdapterErrorCode.BLOCKED,
                message=f"Access blocked (likely bot detection): HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        if code == 404:
            return AdapterError(
                source_id="website",
                error_code=AdapterErrorCode.NOT_FOUND,
                message=f"Page not found: HTTP {code}",
                is_retryable=False,
                raw_status_code=code,
            )
        if code == 401 or code == 407:
            return AdapterError(
                source_id="website",
                error_code=AdapterErrorCode.AUTH_ERROR,
                message=f"Authentication required: HTTP {code}",
                is_retryable=False,
                raw_status_code=code,
            )
        if code >= 500:
            return AdapterError(
                source_id="website",
                error_code=AdapterErrorCode.UNKNOWN,
                message=f"Target server error: HTTP {code}",
                is_retryable=True,
                raw_status_code=code,
            )
        return AdapterError(
            source_id="website",
            error_code=AdapterErrorCode.UNKNOWN,
            message=f"Unexpected HTTP status: {code}",
            is_retryable=False,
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
        url = candidate.website
        if not url:
            return None
        return FetchRequestSpec(
            url=url.rstrip("/"),
            method="GET",
            headers={
                "User-Agent": _BOT_UA,
                "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
            },
            timeout_seconds=context.timeout_seconds,
            requires_browser_rendering=self._config.get("use_browser", False),
            metadata={
                "page_type": "detail",
                "base_url": url,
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

        base_url = raw.metadata.get("base_url", raw.source_url)
        detail = self._extract_candidate(raw.body, base_url, raw.source_url, "detail")
        if not detail:
            return ParseDetailResult(candidate=candidate)

        enriched_fields: list[str] = []

        if detail.description and not candidate.description:
            candidate.description = detail.description
            enriched_fields.append("description")
        if detail.linkedin_url and not candidate.linkedin_url:
            candidate.linkedin_url = detail.linkedin_url
            enriched_fields.append("linkedin_url")
        if detail.email and not candidate.email:
            candidate.email = detail.email
            enriched_fields.append("email")
        if detail.phone and not candidate.phone:
            candidate.phone = detail.phone
            enriched_fields.append("phone")
        if detail.industry and not candidate.industry:
            candidate.industry = detail.industry
            enriched_fields.append("industry")

        return ParseDetailResult(candidate=candidate, enriched_fields=enriched_fields)

    # ── HTML extraction helpers ───────────────────────────────────────────────

    def _extract_candidate(
        self,
        body: bytes,
        base_url: str,
        source_url: str,
        page_type: str,
    ) -> DiscoveredCandidate | None:
        try:
            html = body.decode("utf-8", errors="replace")
        except Exception:
            return None

        parsed = urlparse(base_url)
        domain = parsed.netloc.lstrip("www.") or parsed.path.lstrip("www.")
        if not domain:
            return None

        title = self._extract_tag(html, "title")
        clean_title = self._clean_title(title) if title else None

        og_site_name = self._extract_og(html, "og:site_name")
        og_title = self._extract_og(html, "og:title")
        og_description = self._extract_og(html, "og:description")

        meta_description = self._extract_meta(html, "description")
        meta_keywords = self._extract_meta(html, "keywords")

        linkedin_url = self._extract_link_href(html, "linkedin.com/company")
        email = self._extract_email(html)
        phone = self._extract_phone(html)

        company_name = og_site_name or clean_title or domain

        # Confidence: detail page is more reliable than subpage stub
        confidence = 0.6 if page_type == "homepage" else 0.35

        tags: list[str] = []
        if meta_keywords:
            tags = [k.strip() for k in meta_keywords.split(",") if k.strip()][:10]

        return DiscoveredCandidate(
            source_id="website",
            source_record_id=domain,
            company_name=company_name,
            website=base_url,
            domain=domain,
            description=og_description or meta_description,
            linkedin_url=linkedin_url,
            email=email,
            phone=phone,
            tags=tags,
            raw_source_data={
                "page_type": page_type,
                "source_url": source_url,
                "html_byte_length": len(body),
                "title": title,
                "og_site_name": og_site_name,
                "og_title": og_title,
                "og_description": og_description,
                "meta_description": meta_description,
            },
            confidence_score=confidence,
        )

    @staticmethod
    def _extract_tag(html: str, tag: str) -> str | None:
        start = html.lower().find(f"<{tag}>")
        if start == -1:
            return None
        start += len(tag) + 2
        end = html.lower().find(f"</{tag}>", start)
        if end == -1:
            return None
        return html[start:end].strip()

    @staticmethod
    def _clean_title(title: str) -> str:
        for sep in [" | ", " - ", " – ", " — ", " · "]:
            if sep in title:
                return title.split(sep)[0].strip()
        return title.strip()

    @staticmethod
    def _extract_meta(html: str, name: str) -> str | None:
        patterns = [
            rf'<meta[^>]+name=["\']?{re.escape(name)}["\']?[^>]+content=["\']([^"\']+)["\']',
            rf'<meta[^>]+content=["\']([^"\']+)["\'][^>]+name=["\']?{re.escape(name)}["\']?',
        ]
        for pattern in patterns:
            m = re.search(pattern, html, re.IGNORECASE)
            if m:
                return m.group(1).strip()
        return None

    @staticmethod
    def _extract_og(html: str, prop: str) -> str | None:
        patterns = [
            rf'<meta[^>]+property=["\']?{re.escape(prop)}["\']?[^>]+content=["\']([^"\']+)["\']',
            rf'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']?{re.escape(prop)}["\']?',
        ]
        for pattern in patterns:
            m = re.search(pattern, html, re.IGNORECASE)
            if m:
                return m.group(1).strip()
        return None

    @staticmethod
    def _extract_link_href(html: str, domain_fragment: str) -> str | None:
        pattern = rf'href=["\']?(https?://(?:www\.)?{re.escape(domain_fragment)}/[^"\'>\s]*)["\']?'
        m = re.search(pattern, html, re.IGNORECASE)
        return m.group(1) if m else None

    @staticmethod
    def _extract_email(html: str) -> str | None:
        matches = re.findall(
            r'\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b', html
        )
        for email in matches:
            if not _EMAIL_SKIP_PATTERNS.search(email):
                return email.lower()
        return None

    @staticmethod
    def _extract_phone(html: str) -> str | None:
        # Match tel: links first (most reliable)
        tel_match = re.search(r'href=["\']tel:([+\d\s\-\(\)]{7,20})["\']', html, re.IGNORECASE)
        if tel_match:
            return tel_match.group(1).strip()

        # Fallback: visible phone pattern
        matches = re.findall(r'\+?[\d][\d\s\-\.\(\)]{8,18}[\d]', html)
        for phone in matches:
            digits = re.sub(r'\D', '', phone)
            if 8 <= len(digits) <= 15:
                return phone.strip()
        return None
