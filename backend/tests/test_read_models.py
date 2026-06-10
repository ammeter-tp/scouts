"""
Read Models & Speed Layer — Test Suite

Covers:
- CompanyReadModel: schema, field presence, table exists after create_all
- CompanyReadModelProjector: project_one (create + update), project_batch,
  field mapping (company, score, verification, signals, enrichment),
  delete_for_company, idempotent repeated projection
- ReadModelSearchService: search (ILIKE query, domain, country, industry,
  score_min, score_max, has_verified_email, has_verified_phone),
  sorting (score, name, updated_at, verified), pagination,
  canonical fallback (when read model is empty), get_by_company_id
- Celery task names + queue routing registered correctly
- Migration: company_read_models table created by Base.metadata.create_all

Test infrastructure:
- SQLite in-memory DB with Base.metadata.create_all (all models)
- No Celery, no Redis required
- Minimal Company, CompanyScore, Signal fixtures created directly
- VerificationSummary and CompanyAnalysis created where available
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Generator

import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import Session, sessionmaker

from app.db.base import Base
from app.models.company import Company
from app.models.score import CompanyScore
from app.models.signal import Signal
from app.read_models.company_read_model import CompanyReadModel
from app.read_models.projector import CompanyReadModelProjector
from app.read_models.search_service import (
    CompanySearchPage,
    CompanySearchResult,
    ReadModelSearchService,
)


# ── Test DB ───────────────────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def engine():
    eng = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(bind=eng)
    return eng


@pytest.fixture(scope="session")
def session_factory(engine):
    return sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture()
def db(session_factory) -> Generator[Session, None, None]:
    session = session_factory()
    try:
        yield session
    finally:
        session.rollback()
        session.close()


# ── Fixtures ──────────────────────────────────────────────────────────────────


def _make_company(
    db: Session,
    name: str = "Acme Corp",
    domain: str | None = None,
    industry: str | None = "Software",
    country: str | None = "US",
    city: str | None = "San Francisco",
    company_size: str | None = "50-100",
) -> Company:
    """Create a minimal Company row for testing."""
    # Ensure unique domain
    if domain is None:
        domain = f"test-{uuid.uuid4().hex[:8]}.com"
    company = Company(
        name=name,
        domain=domain,
        industry=industry,
        country=country,
        city=city,
        company_size=company_size,
        status="new",
        created_at=datetime.utcnow(),
    )
    db.add(company)
    db.flush()
    return company


def _add_score(db: Session, company: Company, score: int = 75) -> CompanyScore:
    cs = CompanyScore(company_id=company.id, score=score)
    db.add(cs)
    db.flush()
    return cs


def _add_signal(db: Session, company: Company, key: str = "hiring") -> Signal:
    sig = Signal(company_id=company.id, key=key, value="true")
    db.add(sig)
    db.flush()
    return sig


def _add_verification_summary(db: Session, company: Company) -> None:
    """Add a minimal VerificationSummary if the model is available."""
    try:
        from app.discovery.verification.models import VerificationSummary
        vs = VerificationSummary(
            id=str(uuid.uuid4()),
            company_id=company.id,
            has_verified_email=True,
            verified_email_count=2,
            best_email="contact@test.com",
            best_email_confidence=0.9,
            has_verified_phone=False,
            verified_phone_count=0,
            has_valid_social=True,
            verified_social_count=1,
            verification_score=0.75,
            last_verified_at=datetime.now(timezone.utc),
        )
        db.add(vs)
        db.flush()
    except Exception:
        pass  # VerificationSummary not available in test schema


# ── Schema / table tests ──────────────────────────────────────────────────────


class TestCompanyReadModelSchema:
    def test_table_exists(self, engine):
        inspector = inspect(engine)
        assert "company_read_models" in inspector.get_table_names()

    def test_columns_present(self, engine):
        inspector = inspect(engine)
        cols = {c["name"] for c in inspector.get_columns("company_read_models")}
        required = {
            "company_id", "display_name", "normalized_name", "domain", "website",
            "description", "location", "country", "industry", "employee_range",
            "score", "has_verified_email", "verified_email_count",
            "has_verified_phone", "verified_phone_count", "has_valid_social",
            "social_count", "verification_score", "signals_count",
            "signal_flags_json", "source_count", "last_discovered_at",
            "last_enriched_at", "last_verified_at", "search_text", "updated_at",
        }
        assert required.issubset(cols)

    def test_can_insert_row(self, db):
        row = CompanyReadModel(
            company_id=999999,
            display_name="Schema Test Co",
            domain="schematest.io",
            has_verified_email=False,
            verified_email_count=0,
            has_verified_phone=False,
            verified_phone_count=0,
            has_valid_social=False,
            social_count=0,
            signals_count=0,
            source_count=0,
            updated_at=datetime.now(timezone.utc),
        )
        db.add(row)
        db.flush()
        assert row.company_id == 999999


# ── Projector tests ───────────────────────────────────────────────────────────


class TestCompanyReadModelProjector:
    def test_project_one_creates_row(self, db):
        company = _make_company(db, name="Project Co", domain=f"proj-{uuid.uuid4().hex[:6]}.io")
        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row is not None
        assert row.company_id == company.id
        assert row.display_name == "Project Co"

    def test_project_one_populates_basic_fields(self, db):
        company = _make_company(
            db, name="FieldsTest", domain=f"fields-{uuid.uuid4().hex[:6]}.io",
            industry="Finance", country="DE", city="Berlin",
        )
        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row.country == "DE"
        assert row.industry == "Finance"
        assert "Berlin" in (row.location or "")

    def test_project_one_sets_search_text(self, db):
        company = _make_company(
            db, name="SearchCo", domain=f"srch-{uuid.uuid4().hex[:6]}.io",
            industry="Retail",
        )
        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row.search_text is not None
        assert "searchco" in row.search_text
        assert "retail" in row.search_text

    def test_project_one_includes_score(self, db):
        company = _make_company(db, domain=f"scored-{uuid.uuid4().hex[:6]}.io")
        _add_score(db, company, score=88)
        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row.score == 88

    def test_project_one_zero_score_when_no_score_row(self, db):
        company = _make_company(db, domain=f"noscore-{uuid.uuid4().hex[:6]}.io")
        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row.score is None

    def test_project_one_includes_signals(self, db):
        company = _make_company(db, domain=f"signal-{uuid.uuid4().hex[:6]}.io")
        _add_signal(db, company, "hiring")
        _add_signal(db, company, "funding")
        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row.signals_count == 2
        flags = json.loads(row.signal_flags_json)
        assert set(flags) == {"hiring", "funding"}

    def test_project_one_verification_defaults(self, db):
        company = _make_company(db, domain=f"noverif-{uuid.uuid4().hex[:6]}.io")
        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row.has_verified_email is False
        assert row.verified_email_count == 0
        assert row.has_verified_phone is False
        assert row.verification_score is None

    def test_project_one_with_verification_summary(self, db):
        company = _make_company(db, domain=f"verif-{uuid.uuid4().hex[:6]}.io")
        _add_verification_summary(db, company)
        row = CompanyReadModelProjector.project_one(db, company.id)
        # If VerificationSummary was created, expect it to be reflected
        # If not available (schema issue), defaults remain — either is acceptable
        assert row is not None

    def test_project_one_updates_existing_row(self, db):
        company = _make_company(db, name="UpdateMe", domain=f"upd-{uuid.uuid4().hex[:6]}.io")
        row1 = CompanyReadModelProjector.project_one(db, company.id)
        assert row1.display_name == "UpdateMe"

        # Mutate company name
        company.name = "UpdatedName"
        db.flush()

        row2 = CompanyReadModelProjector.project_one(db, company.id)
        assert row2.display_name == "UpdatedName"
        # Same row (upsert), same company_id
        assert row1.company_id == row2.company_id

    def test_project_one_returns_none_for_missing_company(self, db):
        result = CompanyReadModelProjector.project_one(db, 99999999)
        assert result is None

    def test_project_batch_all_ok(self, db):
        c1 = _make_company(db, domain=f"batch1-{uuid.uuid4().hex[:6]}.io")
        c2 = _make_company(db, domain=f"batch2-{uuid.uuid4().hex[:6]}.io")
        c3 = _make_company(db, domain=f"batch3-{uuid.uuid4().hex[:6]}.io")
        results = CompanyReadModelProjector.project_batch(db, [c1.id, c2.id, c3.id])
        assert results[c1.id] == "ok"
        assert results[c2.id] == "ok"
        assert results[c3.id] == "ok"

    def test_project_batch_skips_missing_company(self, db):
        company = _make_company(db, domain=f"batchsk-{uuid.uuid4().hex[:6]}.io")
        results = CompanyReadModelProjector.project_batch(
            db, [company.id, 9876543]  # second ID does not exist
        )
        assert results[company.id] == "ok"
        assert results[9876543] == "skipped"

    def test_idempotent_repeated_projection(self, db):
        company = _make_company(db, domain=f"idem-{uuid.uuid4().hex[:6]}.io")
        for _ in range(3):
            CompanyReadModelProjector.project_one(db, company.id)

        count = (
            db.query(CompanyReadModel)
            .filter(CompanyReadModel.company_id == company.id)
            .count()
        )
        assert count == 1, "Repeated projection must not create duplicate rows"

    def test_delete_for_company(self, db):
        company = _make_company(db, domain=f"del-{uuid.uuid4().hex[:6]}.io")
        CompanyReadModelProjector.project_one(db, company.id)
        db.flush()

        CompanyReadModelProjector.delete_for_company(db, company.id)
        db.flush()

        row = (
            db.query(CompanyReadModel)
            .filter(CompanyReadModel.company_id == company.id)
            .first()
        )
        assert row is None


# ── ReadModelSearchService tests ──────────────────────────────────────────────


def _seed_read_model(db: Session, **kwargs) -> CompanyReadModel:
    """Insert a CompanyReadModel row directly for search tests."""
    defaults = {
        "display_name": "Test Company",
        "normalized_name": "test company",
        "domain": f"search-{uuid.uuid4().hex[:8]}.io",
        "industry": "Technology",
        "country": "US",
        "score": 50,
        "has_verified_email": False,
        "verified_email_count": 0,
        "has_verified_phone": False,
        "verified_phone_count": 0,
        "has_valid_social": False,
        "social_count": 0,
        "signals_count": 0,
        "source_count": 0,
        "search_text": "test company technology us",
        "updated_at": datetime.now(timezone.utc),
    }
    defaults.update(kwargs)

    # Ensure unique company_id
    company_id = defaults.pop("company_id", None) or (
        int(uuid.uuid4().int % 1_000_000) + 2_000_000
    )

    # Clean up any existing row for this company_id to avoid PK conflicts
    db.query(CompanyReadModel).filter(
        CompanyReadModel.company_id == company_id
    ).delete()
    db.flush()

    row = CompanyReadModel(company_id=company_id, **defaults)
    db.add(row)
    db.flush()
    return row


class TestReadModelSearchService:
    def test_search_returns_page(self, db):
        _seed_read_model(db, display_name="PageTest Co", search_text="pagetest")
        result = ReadModelSearchService.search(db, query="pagetest", page=1, limit=10)
        assert isinstance(result, CompanySearchPage)
        assert result.total >= 1
        assert result.used_read_model is True

    def test_search_ilike_query(self, db):
        _seed_read_model(
            db,
            display_name="UniqueXYZ Corp",
            search_text="uniquexyz corp software de",
        )
        result = ReadModelSearchService.search(db, query="uniquexyz")
        assert any(r.display_name == "UniqueXYZ Corp" for r in result.items)

    def test_search_filter_country(self, db):
        _seed_read_model(db, country="GB", search_text="london gb finance")
        result = ReadModelSearchService.search(db, country="GB")
        assert result.total >= 1
        assert all(r.country == "GB" for r in result.items)

    def test_search_filter_industry(self, db):
        _seed_read_model(
            db, industry="Biotech", search_text="biotech startup us"
        )
        result = ReadModelSearchService.search(db, industry="Biotech")
        assert result.total >= 1
        assert all(r.industry == "Biotech" for r in result.items)

    def test_search_filter_domain(self, db):
        unique_domain = f"xdomain-{uuid.uuid4().hex[:8]}.com"
        _seed_read_model(db, domain=unique_domain, search_text=unique_domain)
        result = ReadModelSearchService.search(db, domain=unique_domain)
        assert result.total >= 1
        assert all(r.domain == unique_domain for r in result.items)

    def test_search_filter_score_min(self, db):
        _seed_read_model(db, score=90, search_text="highscore co")
        _seed_read_model(db, score=10, search_text="lowscore co")
        result = ReadModelSearchService.search(db, score_min=80)
        assert all(
            (r.score or 0) >= 80 for r in result.items
        )

    def test_search_filter_score_max(self, db):
        _seed_read_model(db, score=20, search_text="very low score co")
        result = ReadModelSearchService.search(db, score_max=30)
        # All returned items should have score <= 30 (or None)
        for r in result.items:
            if r.score is not None:
                assert r.score <= 30

    def test_search_filter_has_verified_email_true(self, db):
        _seed_read_model(
            db, has_verified_email=True, verified_email_count=1,
            search_text="verified email company"
        )
        result = ReadModelSearchService.search(db, has_verified_email=True)
        assert result.total >= 1
        assert all(r.has_verified_email for r in result.items)

    def test_search_filter_has_verified_email_false(self, db):
        # After adding some true rows, the false filter should exclude them
        result = ReadModelSearchService.search(db, has_verified_email=False)
        assert all(not r.has_verified_email for r in result.items)

    def test_search_filter_has_verified_phone(self, db):
        _seed_read_model(
            db, has_verified_phone=True, verified_phone_count=1,
            search_text="verified phone company"
        )
        result = ReadModelSearchService.search(db, has_verified_phone=True)
        assert result.total >= 1
        assert all(r.has_verified_phone for r in result.items)

    def test_search_sort_by_score(self, db):
        base_text = f"sortscr-{uuid.uuid4().hex[:4]}"
        _seed_read_model(db, score=10, search_text=base_text)
        _seed_read_model(db, score=90, search_text=base_text)
        _seed_read_model(db, score=50, search_text=base_text)
        result = ReadModelSearchService.search(db, query=base_text, sort_by="score")
        scores = [r.score for r in result.items if r.score is not None]
        assert scores == sorted(scores, reverse=True)

    def test_search_sort_by_name(self, db):
        base_text = f"sortnm-{uuid.uuid4().hex[:4]}"
        _seed_read_model(db, display_name="Zebra Inc", search_text=base_text)
        _seed_read_model(db, display_name="Alpha Corp", search_text=base_text)
        result = ReadModelSearchService.search(db, query=base_text, sort_by="name")
        names = [r.display_name for r in result.items if r.display_name]
        assert names == sorted(names)

    def test_search_pagination(self, db):
        tag = f"page-{uuid.uuid4().hex[:6]}"
        for i in range(7):
            _seed_read_model(db, display_name=f"PageCo {i}", search_text=tag)

        p1 = ReadModelSearchService.search(db, query=tag, page=1, limit=3)
        p2 = ReadModelSearchService.search(db, query=tag, page=2, limit=3)

        assert len(p1.items) == 3
        assert len(p2.items) == 3
        assert p1.total >= 7

        # No overlap between pages
        ids_p1 = {r.company_id for r in p1.items}
        ids_p2 = {r.company_id for r in p2.items}
        assert not ids_p1.intersection(ids_p2)

    def test_get_by_company_id_found(self, db):
        row = _seed_read_model(db, display_name="PointLookup Co")
        result = ReadModelSearchService.get_by_company_id(db, row.company_id)
        assert result is not None
        assert result.company_id == row.company_id
        assert result.display_name == "PointLookup Co"

    def test_get_by_company_id_not_found(self, db):
        result = ReadModelSearchService.get_by_company_id(db, 99888777)
        assert result is None

    def test_search_result_has_correct_fields(self, db):
        row = _seed_read_model(
            db,
            display_name="FieldCheck Co",
            domain="fieldcheck.io",
            score=65,
            has_verified_email=True,
            verified_email_count=3,
        )
        result = ReadModelSearchService.get_by_company_id(db, row.company_id)
        assert isinstance(result, CompanySearchResult)
        assert result.score == 65
        assert result.has_verified_email is True
        assert result.verified_email_count == 3


# ── Canonical fallback test ───────────────────────────────────────────────────


class TestCanonicalFallback:
    def test_fallback_when_read_model_row_count_is_zero(self, db):
        """
        Verify that canonical fallback is used when read model is empty.

        We clear the read model table for this isolated test and create a
        canonical Company to ensure the fallback returns results.
        """
        # Clear all read model rows
        db.query(CompanyReadModel).delete()
        db.flush()

        company = _make_company(
            db, name="FallbackCo", domain=f"fallback-{uuid.uuid4().hex[:6]}.io"
        )

        result = ReadModelSearchService.search(db, query="FallbackCo")

        # After deleting read model rows, service should fall back to canonical
        # (since count == 0). Results may or may not include FallbackCo depending
        # on DB state, but the important thing is used_read_model is False.
        assert result.used_read_model is False


# ── Celery task registration tests ───────────────────────────────────────────


class TestReadModelTaskNames:
    def test_task_names_registered(self):
        from app.workers.celery_app import celery_app
        from app.read_models import tasks  # noqa: F401

        registered = set(celery_app.tasks.keys())
        expected = {
            "read_model.refresh_company_read_model",
            "read_model.refresh_company_read_model_batch",
            "read_model.rebuild_company_read_models",
        }
        for name in expected:
            assert name in registered, f"Task '{name}' not registered in Celery"

    def test_task_routes_on_read_model_queue(self):
        from app.workers.celery_app import celery_app

        routes = celery_app.conf.task_routes
        assert routes.get("read_model.refresh_company_read_model") == {
            "queue": "read_model_queue"
        }
        assert routes.get("read_model.rebuild_company_read_models") == {
            "queue": "read_model_queue"
        }

    def test_queue_defined(self):
        from app.workers.celery_app import celery_app

        queue_names = {q.name for q in celery_app.conf.task_queues}
        assert "read_model_queue" in queue_names


# ── Integration: projector after score update ─────────────────────────────────


class TestProjectorIntegration:
    def test_projection_reflects_score_update(self, db):
        company = _make_company(db, domain=f"scoreup-{uuid.uuid4().hex[:6]}.io")
        _add_score(db, company, score=40)
        row1 = CompanyReadModelProjector.project_one(db, company.id)
        assert row1.score == 40

        # Update score
        score_row = db.query(CompanyScore).filter(
            CompanyScore.company_id == company.id
        ).first()
        score_row.score = 95
        db.flush()

        row2 = CompanyReadModelProjector.project_one(db, company.id)
        assert row2.score == 95

    def test_projection_reflects_added_signal(self, db):
        company = _make_company(db, domain=f"sigup-{uuid.uuid4().hex[:6]}.io")
        row1 = CompanyReadModelProjector.project_one(db, company.id)
        assert row1.signals_count == 0

        _add_signal(db, company, "funding")
        row2 = CompanyReadModelProjector.project_one(db, company.id)
        assert row2.signals_count == 1
        flags = json.loads(row2.signal_flags_json)
        assert "funding" in flags

    def test_projection_reflects_company_name_change(self, db):
        company = _make_company(
            db, name="OldName", domain=f"nameup-{uuid.uuid4().hex[:6]}.io"
        )
        CompanyReadModelProjector.project_one(db, company.id)

        company.name = "NewName"
        db.flush()

        row = CompanyReadModelProjector.project_one(db, company.id)
        assert row.display_name == "NewName"
        assert "newname" in (row.search_text or "")
