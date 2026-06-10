from __future__ import annotations

import json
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

_YC_ALL = "https://yc-oss.github.io/api/companies/all.json"
_SKIP = {"ycombinator.com", "news.ycombinator.com", "github.com"}


@register_adapter("yc_companies")
class YCCompaniesAdapter(BaseSourceAdapter):
    @property
    def source_metadata(self) -> SourceMetadata:
        return SourceMetadata(
            source_id="yc_companies",
            name="YC Companies",
            source_type=SourceType.DATASET,
            homepage="https://yc-oss.github.io/api/",
            notes="Public YC company dataset (website + description + batch).",
        )

    @property
    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            supports_keyword_search=True,
            supports_filter_by_industry=True,
            supports_filter_by_country=True,
            supports_filter_by_size=False,
            supports_pagination=False,
            supports_detail_page=True,
            returns_contact_data=False,
            max_results_per_query=300,
            requires_authentication=False,
            requires_browser_rendering=False,
        )

    @property
    def rate_policy(self) -> RatePolicyHint:
        return RatePolicyHint(
            requests_per_minute=20,
            min_delay_between_requests_ms=350,
            max_concurrent_requests=1,
            requires_rotating_proxy=False,
            backoff_strategy=BackoffStrategy.LINEAR,
        )

    def __init__(self, config: SourceConfig) -> None:
        self._config = config

    def build_search_requests(
        self,
        query: DiscoveryQuery,
        context: AdapterContext,
    ) -> list[FetchRequestSpec]:
        # Single fetch; filtering happens locally in parser.
        return [
            FetchRequestSpec(
                url=_YC_ALL,
                method="GET",
                headers={
                    "User-Agent": "scouts-discovery/1.0",
                    "Accept": "application/json",
                },
                timeout_seconds=context.timeout_seconds,
                requires_browser_rendering=False,
                metadata={"q": query.query},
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
        rows = payload if isinstance(payload, list) else []
        q = (query.query or "").lower().strip()
        industry = (query.industry or "").lower().strip()
        country = (query.country or "").lower().strip()

        candidates: list[DiscoveredCandidate] = []
        seen: set[str] = set()

        for row in rows:
            website = (row.get("website") or row.get("app_video_public") or "").strip()
            domain = self._domain(website)
            if not domain or domain in seen:
                continue
            if any(domain == d or domain.endswith(f".{d}") for d in _SKIP):
                continue

            name = (row.get("name") or "").strip()
            one_liner = (row.get("one_liner") or "").strip()
            long_desc = (row.get("long_description") or "").strip()
            combined = f"{name} {one_liner} {long_desc} {row.get('industry') or ''} {row.get('subindustry') or ''} {row.get('location') or ''}".lower()

            if q and q not in combined:
                # lightweight token match fallback
                tokens = [t for t in q.split() if len(t) > 2]
                if tokens and not any(t in combined for t in tokens):
                    continue
            if industry and industry not in combined:
                continue
            if country and country not in combined:
                continue

            seen.add(domain)
            description = one_liner or long_desc or None
            tags = ["yc", "startup", "website_first"]
            if row.get("batch"):
                tags.append(str(row["batch"]).lower())

            candidates.append(
                DiscoveredCandidate(
                    source_id="yc_companies",
                    source_record_id=str(row.get("id") or domain),
                    company_name=name or domain.split(".")[0].title(),
                    website=self._website_root(website),
                    domain=domain,
                    description=description[:1200] if description else None,
                    industry=row.get("industry") or row.get("subindustry"),
                    country=row.get("location"),
                    tags=tags,
                    raw_source_data={
                        "batch": row.get("batch"),
                        "team_size": row.get("team_size"),
                        "status": row.get("status"),
                        "location": row.get("location"),
                        "yc_url": row.get("url"),
                        "all_fields": row,
                    },
                    confidence_score=0.82,
                )
            )
            if len(candidates) >= query.max_results:
                break

        return ParseSearchResult(
            candidates=candidates,
            has_more_pages=False,
            raw_item_count=len(rows),
        )

    def classify_error(self, raw_error: RawResponse) -> AdapterError:
        code = raw_error.status_code
        if code == 429:
            return AdapterError("yc_companies", AdapterErrorCode.RATE_LIMITED, "YC API rate-limited", True, code)
        if code in (403, 503):
            return AdapterError("yc_companies", AdapterErrorCode.BLOCKED, f"YC API blocked HTTP {code}", True, code)
        if code >= 500:
            return AdapterError("yc_companies", AdapterErrorCode.UNKNOWN, f"YC API server error {code}", True, code)
        return AdapterError("yc_companies", AdapterErrorCode.UNKNOWN, f"Unexpected HTTP status {code}", False, code)

    @staticmethod
    def _domain(url: str) -> str | None:
        try:
            host = (urlparse(url).hostname or "").lower().lstrip("www.")
            return host if "." in host else None
        except Exception:
            return None

    @staticmethod
    def _website_root(url: str) -> str | None:
        try:
            parsed = urlparse(url)
            if not parsed.scheme or not parsed.netloc:
                return None
            return f"{parsed.scheme}://{parsed.netloc}"
        except Exception:
            return None

