from __future__ import annotations

from dataclasses import dataclass
from unittest.mock import MagicMock, patch

from app.discovery.fetch.health import SourceHealthStats
from app.discovery.models.source import DiscoverySource
from app.read_models.company_read_model import CompanyReadModel
from app.search.intelligence.budget_estimator import DiscoveryBudgetEstimator
from app.search.intelligence.models import (
    BudgetSummary,
    CoverageEstimate,
    DatabasePhaseConfig,
    DiscoveryPhaseConfig,
    SearchPlan,
    SourcePlanItem,
)
from app.search.intelligence.query_normalizer import QueryNormalizationService
from app.search.intelligence.source_selector import DiscoverySourceSelector
from tests.conftest import TestingSessionLocal


def test_query_normalization_extracts_structure() -> None:
    q = QueryNormalizationService.interpret(
        "Find fresh fintech agencies in UK with emails and websites 10-50",
        desired_limit=30,
    )
    assert q.raw_text.startswith("Find fresh")
    assert q.normalized_text.startswith("find fresh fintech")
    assert "fintech" in q.industries
    assert "united kingdom" in q.locations
    assert q.company_size == "10-50"
    assert q.contact_required is True
    assert q.website_required is True
    assert q.inferred_intent.wants_fresh_data is True


def test_query_normalization_is_deterministic() -> None:
    q1 = QueryNormalizationService.interpret("B2B cybersecurity providers in US")
    q2 = QueryNormalizationService.interpret("B2B cybersecurity providers in US")
    assert q1.model_dump() == q2.model_dump()


def test_source_selection_excludes_unhealthy_and_disabled_sources() -> None:
    db = TestingSessionLocal()
    try:
        db.query(SourceHealthStats).delete()
        db.query(DiscoverySource).delete()
        db.add_all(
            [
                DiscoverySource(
                    source_id="directory_stub",
                    name="Directory",
                    source_type="directory",
                    is_enabled=True,
                    config={},
                ),
                DiscoverySource(
                    source_id="website",
                    name="Website",
                    source_type="website",
                    is_enabled=False,
                    config={},
                ),
                DiscoverySource(
                    source_id="dataset_stub",
                    name="Dataset",
                    source_type="dataset",
                    is_enabled=True,
                    config={},
                ),
            ]
        )
        db.add(
            SourceHealthStats(
                source_id="directory_stub",
                domain=None,
                health_status="healthy",
            )
        )
        db.add(
            SourceHealthStats(
                source_id="website",
                domain=None,
                health_status="paused",
            )
        )
        db.commit()

        query = QueryNormalizationService.interpret("software agencies in germany")
        selected = DiscoverySourceSelector.select_sources(db, query)
        ids = [s.source_id for s in selected]
        assert "directory_stub" in ids
        assert "website" not in ids
        assert "dataset_stub" not in ids
    finally:
        db.close()


def test_budget_estimation_is_bounded() -> None:
    query = QueryNormalizationService.interpret("broad software companies in us", desired_limit=200)
    selected = [
        SourcePlanItem(
            source_id="directory_stub",
            priority=1,
            budget=0,
            rationale="capability_match",
            health_status="healthy",
            supports_contact_data=False,
            requires_browser=False,
        ),
        SourcePlanItem(
            source_id="website",
            priority=2,
            budget=0,
            rationale="capability_match",
            health_status="healthy",
            supports_contact_data=True,
            requires_browser=False,
        ),
    ]
    planned, summary = DiscoveryBudgetEstimator.assign_budgets(query, selected)
    assert summary.total_budget <= summary.max_total_budget
    assert all(item.budget <= summary.per_source_cap for item in planned)


def test_auto_mode_database_path_when_coverage_is_enough(client, auth_headers) -> None:
    db = TestingSessionLocal()
    try:
        db.add(
            CompanyReadModel(
                company_id=9876541,
                display_name="Acme Software",
                normalized_name="acme software",
                domain="acme-soft.example",
                industry="software",
                country="united states",
                has_verified_email=True,
                verified_email_count=1,
                has_verified_phone=False,
                verified_phone_count=0,
                has_valid_social=False,
                social_count=0,
                signals_count=0,
                source_count=1,
                search_text="acme software united states",
            )
        )
        db.commit()
    finally:
        db.close()

    resp = client.post(
        "/search/auto",
        json={"query": "acme software united states", "mode": "auto", "limit": 10},
        headers=auth_headers,
    )
    assert resp.status_code == 200, resp.text
    payload = resp.json()
    assert payload["strategy_outcome"] in ("DATABASE_ONLY", "DATABASE_WITH_DISCOVERY_FALLBACK")
    assert payload["selected_mode"] in ("database", "hybrid")


def test_auto_mode_triggers_discovery_when_coverage_low(client, auth_headers) -> None:
    fake_job_id = "8d9f34b2-3d7d-4cb2-810f-01c531271111"

    @dataclass
    class _FakeJob:
        id: str
        status: str = "pending"
        total_sources: int = 1

    with patch("app.api.search_v2.SearchStrategyService.build_plan") as mock_plan:
        with patch("app.api.search_v2._discovery_service.create_job", return_value=_FakeJob(fake_job_id)):
            with patch("app.api.search_v2.start_discovery_job") as mock_task:
                mock_task.apply_async = MagicMock()
                normalized = QueryNormalizationService.interpret("fresh fintech emails", desired_limit=20)
                mock_plan.return_value = SearchPlan(
                    selected_mode="auto",
                    strategy_outcome="DISCOVERY_ONLY",
                    normalized_query=normalized,
                    source_plan=[
                        SourcePlanItem(
                            source_id="directory_stub",
                            priority=1,
                            budget=40,
                            rationale="capability_match",
                            health_status="healthy",
                            supports_contact_data=False,
                            requires_browser=False,
                        )
                    ],
                    database_phase=DatabasePhaseConfig(enabled=False),
                    discovery_phase=DiscoveryPhaseConfig(
                        enabled=True,
                        max_results=40,
                        max_pages=3,
                        source_ids=["directory_stub"],
                        source_budgets={"directory_stub": 40},
                    ),
                    coverage=CoverageEstimate(
                        estimated_count=0,
                        sample_count=0,
                        sample_verified_ratio=0.0,
                        sample_fresh_ratio=0.0,
                        has_enough_coverage=False,
                        threshold_count=10,
                    ),
                    budget=BudgetSummary(total_budget=40, max_total_budget=300, per_source_cap=120),
                    reasoning=["db_no_relevant_results"],
                )
                resp = client.post(
                    "/search/auto",
                    json={"query": "fresh fintech emails", "mode": "auto", "limit": 20},
                    headers=auth_headers,
                )

    assert resp.status_code == 200, resp.text
    payload = resp.json()
    assert payload["discovery_started"] is True
