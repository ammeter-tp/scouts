from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy.orm import Session

from app.core.config import settings
from app.discovery.adapters import AdapterFactory
from app.discovery.fetch.health import SourceHealthStats
from app.discovery.models.source import DiscoverySource
from app.search.intelligence.models import SourcePlanItem, StructuredQuery


@dataclass
class _ScoredSource:
    source_id: str
    score: int
    rationale: str
    health_status: str
    supports_contact_data: bool
    requires_browser: bool


class DiscoverySourceSelector:
    """Capability-aware deterministic source selector."""

    @classmethod
    def select_sources(
        cls,
        db: Session,
        structured_query: StructuredQuery,
        *,
        max_sources: int | None = None,
        explicit_source_ids: list[str] | None = None,
    ) -> list[SourcePlanItem]:
        db_sources = {
            row.source_id: row
            for row in db.query(DiscoverySource).filter(DiscoverySource.is_enabled == True).all()  # noqa: E712
        }
        health_rows = {
            row.source_id: row.health_status
            for row in db.query(SourceHealthStats).filter(SourceHealthStats.domain.is_(None)).all()
        }
        max_n = max_sources or settings.SEARCH_AUTO_MAX_DISCOVERY_SOURCES
        scored: list[_ScoredSource] = []

        for source_id in sorted(AdapterFactory.registered_ids()):
            if explicit_source_ids and source_id not in explicit_source_ids:
                continue
            if source_id not in db_sources and not explicit_source_ids:
                continue
            # Generic auto planning does not have a concrete URL for website adapter.
            if not explicit_source_ids and source_id == "website":
                continue

            adapter = AdapterFactory.get(source_id)
            caps = adapter.capabilities
            meta = adapter.source_metadata
            health = health_rows.get(source_id, "healthy")

            # Dataset adapter is ingestion-oriented; avoid in live auto planning.
            if not explicit_source_ids and meta.source_type.value == "dataset":
                continue
            if health == "paused":
                continue
            if not explicit_source_ids and health == "cooldown":
                continue

            compatible, reason = cls._is_compatible(structured_query, caps)
            if not compatible:
                continue

            score = cls._score_source(
                source_id=source_id,
                structured_query=structured_query,
                source_type=meta.source_type.value,
                caps=caps,
                health=health,
            )
            scored.append(
                _ScoredSource(
                    source_id=source_id,
                    score=score,
                    rationale=reason,
                    health_status=health,
                    supports_contact_data=caps.returns_contact_data,
                    requires_browser=caps.requires_browser_rendering,
                )
            )

        scored.sort(key=lambda s: (-s.score, s.source_id))
        picked = scored[: max(1, max_n)] if scored else []
        return [
            SourcePlanItem(
                source_id=s.source_id,
                priority=i + 1,
                budget=0,
                rationale=s.rationale,
                health_status=s.health_status,
                supports_contact_data=s.supports_contact_data,
                requires_browser=s.requires_browser,
            )
            for i, s in enumerate(picked)
        ]

    @staticmethod
    def _is_compatible(structured_query: StructuredQuery, caps) -> tuple[bool, str]:
        if structured_query.website_required and not caps.supports_detail_page:
            return False, "website_required_but_source_not_detail_capable"
        # Contact-required queries can still use website/detail sources and rely on
        # downstream enrichment to extract contacts.
        if structured_query.contact_required and not (caps.returns_contact_data or caps.supports_detail_page):
            return False, "contact_required_but_source_not_enrichable"
        if structured_query.industries and not caps.supports_filter_by_industry:
            return False, "industry_filter_not_supported"
        if structured_query.locations and not caps.supports_filter_by_country:
            return False, "location_filter_not_supported"
        return True, "capability_match"

    @staticmethod
    def _score_source(
        source_id: str,
        structured_query: StructuredQuery,
        source_type: str,
        caps,
        health: str,
    ) -> int:
        score = 100
        type_bonus = {"directory": 28, "website": 30, "search_engine": 20, "api": 18, "dataset": 2}
        score += type_bonus.get(source_type, 5)
        if structured_query.contact_required and caps.returns_contact_data:
            score += 18
        if structured_query.contact_required and caps.supports_detail_page:
            score += 10
        if structured_query.website_required and caps.supports_detail_page:
            score += 12
        if structured_query.inferred_intent.broad_query and caps.supports_pagination:
            score += 8
        if caps.requires_browser_rendering:
            score -= 8
        # Data-density heuristics by capability shape.
        if caps.supports_detail_page:
            score += 10
        if caps.returns_contact_data:
            score += 12
        if caps.supports_pagination:
            score += 6
        health_penalty = {"healthy": 0, "degraded": 12, "cooldown": 30}
        score -= health_penalty.get(health, 0)
        # Penalize known thin fallback source; prioritize richer website-first source.
        if source_id == "duckduckgo_web":
            score -= 40
        if source_id == "bing_rss_web":
            score += 25
        if source_id == "hn_algolia_api":
            score += 30
        if source_id == "search_api":
            score += 26
        if source_id == "yc_companies":
            score += 34
        if source_id == "product_hunt":
            score += 22
        if source_id == "clutch":
            score += 42
        return score
