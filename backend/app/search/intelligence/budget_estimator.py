from __future__ import annotations

from app.core.config import settings
from app.search.intelligence.models import BudgetSummary, SourcePlanItem, StructuredQuery


class DiscoveryBudgetEstimator:
    """Deterministic and bounded budget estimator."""

    @classmethod
    def assign_budgets(
        cls,
        structured_query: StructuredQuery,
        source_plan: list[SourcePlanItem],
    ) -> tuple[list[SourcePlanItem], BudgetSummary]:
        if not source_plan:
            return source_plan, BudgetSummary(
                total_budget=0,
                max_total_budget=settings.SEARCH_AUTO_MAX_TOTAL_BUDGET,
                per_source_cap=settings.SEARCH_AUTO_MAX_PER_SOURCE_BUDGET,
            )

        base_multiplier = 1.4 if structured_query.inferred_intent.broad_query else 1.1
        if structured_query.contact_required:
            base_multiplier += 0.25
        total_budget = int(structured_query.desired_limit * base_multiplier)
        total_budget = max(structured_query.desired_limit, total_budget)
        total_budget = min(total_budget, settings.SEARCH_AUTO_MAX_TOTAL_BUDGET)

        weights = []
        for item in source_plan:
            weight = 1.0 / item.priority
            if item.health_status == "healthy":
                weight *= 1.0
            elif item.health_status == "degraded":
                weight *= 0.75
            elif item.health_status == "cooldown":
                weight *= 0.5
            if item.requires_browser:
                weight *= 0.85
            weights.append(weight)

        total_weight = sum(weights) or 1.0
        assigned: list[SourcePlanItem] = []
        remaining = total_budget

        for i, item in enumerate(source_plan):
            raw = int(total_budget * (weights[i] / total_weight))
            budget = max(1, raw)
            budget = min(budget, settings.SEARCH_AUTO_MAX_PER_SOURCE_BUDGET)
            if i == len(source_plan) - 1:
                budget = max(1, min(settings.SEARCH_AUTO_MAX_PER_SOURCE_BUDGET, remaining))
            remaining -= budget
            assigned.append(item.model_copy(update={"budget": budget}))

        return assigned, BudgetSummary(
            total_budget=sum(item.budget for item in assigned),
            max_total_budget=settings.SEARCH_AUTO_MAX_TOTAL_BUDGET,
            per_source_cap=settings.SEARCH_AUTO_MAX_PER_SOURCE_BUDGET,
        )
