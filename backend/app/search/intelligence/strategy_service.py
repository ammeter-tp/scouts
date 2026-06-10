from __future__ import annotations

import logging

from sqlalchemy.orm import Session

from app.core.config import settings
from app.read_models.search_service import ReadModelSearchService
from app.search.intelligence.budget_estimator import DiscoveryBudgetEstimator
from app.search.intelligence.models import (
    CoverageEstimate,
    DatabasePhaseConfig,
    DiscoveryPhaseConfig,
    SearchMode,
    SearchPlan,
    StrategyOutcome,
    StructuredQuery,
)
from app.search.intelligence.source_selector import DiscoverySourceSelector

logger = logging.getLogger(__name__)


class SearchStrategyService:
    """Query intelligence layer between request and execution."""

    @classmethod
    def build_plan(
        cls,
        db: Session,
        *,
        mode: SearchMode,
        query: StructuredQuery,
        explicit_sources: list[str] | None = None,
    ) -> SearchPlan:
        if mode == "database":
            return SearchPlan(
                selected_mode="database",
                strategy_outcome="DATABASE_ONLY",
                normalized_query=query,
                database_phase=DatabasePhaseConfig(
                    enabled=True,
                    page=1,
                    limit=query.desired_limit,
                    min_acceptable_results=min(query.desired_limit, settings.SEARCH_AUTO_DB_MIN_RESULTS),
                ),
                discovery_phase=DiscoveryPhaseConfig(enabled=False),
                reasoning=["explicit_database_mode"],
            )

        if mode == "discovery":
            source_plan = DiscoverySourceSelector.select_sources(
                db,
                query,
                explicit_source_ids=explicit_sources,
            )
            source_plan, budget = DiscoveryBudgetEstimator.assign_budgets(query, source_plan)
            return SearchPlan(
                selected_mode="discovery",
                strategy_outcome="DISCOVERY_ONLY",
                normalized_query=query,
                source_plan=source_plan,
                database_phase=DatabasePhaseConfig(enabled=False),
                discovery_phase=DiscoveryPhaseConfig(
                    enabled=True,
                    max_results=max(query.desired_limit, budget.total_budget),
                    source_ids=[s.source_id for s in source_plan],
                    source_budgets={s.source_id: s.budget for s in source_plan},
                ),
                budget=budget,
                reasoning=["explicit_discovery_mode"],
            )

        coverage = cls._estimate_coverage(db, query)
        strategy, reasons = cls._decide_auto_strategy(query, coverage)

        source_plan = DiscoverySourceSelector.select_sources(
            db,
            query,
            explicit_source_ids=explicit_sources,
        )
        source_plan, budget = DiscoveryBudgetEstimator.assign_budgets(query, source_plan)

        db_phase_enabled = strategy in ("DATABASE_ONLY", "DATABASE_THEN_DISCOVERY", "DATABASE_WITH_DISCOVERY_FALLBACK")
        discovery_enabled = strategy in ("DISCOVERY_ONLY", "DATABASE_THEN_DISCOVERY", "DATABASE_WITH_DISCOVERY_FALLBACK")
        min_ok = min(query.desired_limit, max(settings.SEARCH_AUTO_DB_MIN_RESULTS, int(query.desired_limit * 0.5)))

        plan = SearchPlan(
            selected_mode="auto",
            strategy_outcome=strategy,
            normalized_query=query,
            source_plan=source_plan,
            database_phase=DatabasePhaseConfig(
                enabled=db_phase_enabled,
                page=1,
                limit=query.desired_limit,
                min_acceptable_results=min_ok,
            ),
            discovery_phase=DiscoveryPhaseConfig(
                enabled=discovery_enabled,
                max_results=max(query.desired_limit, budget.total_budget if budget else query.desired_limit),
                source_ids=[s.source_id for s in source_plan],
                source_budgets={s.source_id: s.budget for s in source_plan},
            ),
            coverage=coverage,
            budget=budget,
            reasoning=reasons,
        )
        logger.info(
            "search_plan_built mode=auto outcome=%s coverage=%s sources=%s budget=%s reasons=%s",
            plan.strategy_outcome,
            plan.coverage.estimated_count if plan.coverage else None,
            [s.source_id for s in plan.source_plan],
            plan.budget.total_budget if plan.budget else None,
            plan.reasoning,
        )
        return plan

    @staticmethod
    def _estimate_coverage(db: Session, query: StructuredQuery) -> CoverageEstimate:
        estimated_count, sample = ReadModelSearchService.estimate_coverage(
            db=db,
            query=query.normalized_text or query.raw_text,
            country=query.locations[0] if query.locations else None,
            industry=query.industries[0] if query.industries else None,
            desired_limit=query.desired_limit,
        )
        sample_count = len(sample.items)
        verified = sum(1 for item in sample.items if item.has_verified_email or item.has_verified_phone)
        fresh = sum(1 for item in sample.items if item.last_discovered_at is not None)
        threshold = max(
            settings.SEARCH_AUTO_DB_MIN_RESULTS,
            int(query.desired_limit * settings.SEARCH_AUTO_DB_COVERAGE_RATIO),
        )
        return CoverageEstimate(
            estimated_count=estimated_count,
            sample_count=sample_count,
            sample_verified_ratio=(verified / sample_count) if sample_count else 0.0,
            sample_fresh_ratio=(fresh / sample_count) if sample_count else 0.0,
            has_enough_coverage=estimated_count >= threshold,
            threshold_count=threshold,
        )

    @staticmethod
    def _decide_auto_strategy(
        query: StructuredQuery,
        coverage: CoverageEstimate,
    ) -> tuple[StrategyOutcome, list[str]]:
        reasons: list[str] = []
        if query.inferred_intent.wants_fresh_data:
            reasons.append("fresh_data_requested")
            if coverage.estimated_count >= coverage.threshold_count:
                reasons.append("db_has_baseline_but_freshness_prefers_hybrid")
                return "DATABASE_THEN_DISCOVERY", reasons
            reasons.append("db_coverage_low_and_freshness_requested")
            return "DISCOVERY_ONLY", reasons

        if coverage.has_enough_coverage and coverage.sample_verified_ratio >= 0.25:
            reasons.append("db_coverage_sufficient")
            reasons.append("db_quality_sufficient")
            return "DATABASE_ONLY", reasons

        if query.website_required or query.contact_required:
            reasons.append("query_requires_external_data_shape")
            if coverage.estimated_count > 0:
                reasons.append("use_db_with_discovery_fallback")
                return "DATABASE_WITH_DISCOVERY_FALLBACK", reasons
            return "DISCOVERY_ONLY", reasons

        if query.inferred_intent.broad_query and coverage.estimated_count < coverage.threshold_count:
            reasons.append("broad_query_low_db_coverage")
            return "DATABASE_THEN_DISCOVERY", reasons

        if coverage.estimated_count == 0:
            reasons.append("db_no_relevant_results")
            return "DISCOVERY_ONLY", reasons

        reasons.append("default_hybrid_fallback")
        return "DATABASE_WITH_DISCOVERY_FALLBACK", reasons
