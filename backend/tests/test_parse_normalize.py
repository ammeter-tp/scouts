"""
Parse / Normalize / Canonical Merge — Test Suite

Covers:
- ParsePersistenceService: persist candidates, idempotency, contact/social linkage
- NormalizationService: domain, website, name, phone, social normalization
- CanonicalMatchService: exact domain match, name+country match, no-match
- CanonicalMergeService: create new company, merge into existing, field provenance
- FieldProvenance: creation, idempotency, provenance type
- DiscoveryJobResult linkage: company_id + normalization_status updates
- Full pipeline: persist → normalize → match → merge → link

Test infrastructure:
- SQLite in-memory DB
- No Celery / no Redis required
- Minimal Company / DiscoveryJob fixtures
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Generator

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from app.db.base import Base
from app.discovery.adapters.base import DiscoveredCandidate
from app.discovery.merge.matcher import CanonicalMatchService, MatchType
from app.discovery.merge.merger import CanonicalMergeService
from app.discovery.normalize.service import NormalizationService
from app.discovery.parse.models import (
    FieldProvenance,
    MergeStatus,
    ParsedCompany,
    ParsedContact,
    ParsedContactType,
    ParsedSocial,
    ProvenanceType,
)
from app.discovery.parse.service import ParsePersistenceService
from app.models.company import Company


# ── Test DB setup ─────────────────────────────────────────────────────────────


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


def _candidate(
    name: str = "Acme Corp",
    domain: str | None = "acme.com",
    website: str | None = "https://acme.com",
    country: str | None = "US",
    city: str | None = "San Francisco",
    source_id: str = "test_source",
    record_id: str | None = None,
    email: str | None = None,
    phone: str | None = None,
    linkedin: str | None = None,
    confidence: float | None = 0.9,
) -> DiscoveredCandidate:
    return DiscoveredCandidate(
        source_id=source_id,
        source_record_id=record_id or str(uuid.uuid4()),
        company_name=name,
        domain=domain,
        website=website,
        country=country,
        city=city,
        email=email,
        phone=phone,
        linkedin_url=linkedin,
        confidence_score=confidence,
    )


def _company(
    db: Session,
    name: str = "Existing Corp",
    domain: str | None = "existing.com",
    country: str | None = "US",
) -> Company:
    c = Company(name=name, domain=domain, country=country, status="discovered")
    db.add(c)
    db.flush()
    return c


def _parsed_company(
    db: Session,
    source_id: str = "test",
    raw_name: str = "Test Corp",
    raw_domain: str | None = "test.com",
    raw_country: str | None = "US",
    norm_domain: str | None = None,
    norm_name: str | None = None,
    job_source_id: str | None = None,
    external_id: str | None = None,
) -> ParsedCompany:
    pc = ParsedCompany(
        source_id=source_id,
        discovery_job_source_id=job_source_id or str(uuid.uuid4()),
        external_id=external_id or str(uuid.uuid4()),
        raw_name=raw_name,
        raw_domain=raw_domain,
        raw_country=raw_country,
        norm_domain=norm_domain or NormalizationService.normalize_domain(raw_domain),
        norm_name=norm_name or NormalizationService.normalize_company_name(raw_name),
    )
    db.add(pc)
    db.flush()
    return pc


# ═════════════════════════════════════════════════════════════════════════════
# I. NormalizationService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestNormalizeDomain:
    def test_strip_https_scheme(self):
        assert NormalizationService.normalize_domain("https://example.com") == "example.com"

    def test_strip_http_scheme(self):
        assert NormalizationService.normalize_domain("http://example.com") == "example.com"

    def test_strip_www(self):
        assert NormalizationService.normalize_domain("www.example.com") == "example.com"

    def test_strip_www_from_url(self):
        assert NormalizationService.normalize_domain("https://www.Example.com/about") == "example.com"

    def test_lowercase(self):
        assert NormalizationService.normalize_domain("EXAMPLE.COM") == "example.com"

    def test_strip_path(self):
        assert NormalizationService.normalize_domain("example.com/products/x") == "example.com"

    def test_strip_query(self):
        assert NormalizationService.normalize_domain("example.com?ref=abc") == "example.com"

    def test_strip_port(self):
        assert NormalizationService.normalize_domain("example.com:8080") == "example.com"

    def test_none_returns_none(self):
        assert NormalizationService.normalize_domain(None) is None

    def test_empty_string_returns_none(self):
        assert NormalizationService.normalize_domain("") is None

    def test_no_dot_returns_none(self):
        assert NormalizationService.normalize_domain("localhost") is None

    def test_subdomain_preserved(self):
        assert NormalizationService.normalize_domain("api.example.com") == "api.example.com"

    def test_trailing_slash_stripped(self):
        assert NormalizationService.normalize_domain("example.com/") == "example.com"


class TestNormalizeWebsite:
    def test_adds_scheme(self):
        result = NormalizationService.normalize_website("example.com")
        assert result.startswith("https://")

    def test_strips_tracking_params(self):
        url = "https://example.com/page?utm_source=google&ref=abc&real=value"
        result = NormalizationService.normalize_website(url)
        assert "utm_source" not in result
        assert "real=value" in result

    def test_preserves_path(self):
        result = NormalizationService.normalize_website("https://example.com/company/about")
        assert "/company/about" in result

    def test_strips_fragment(self):
        result = NormalizationService.normalize_website("https://example.com/page#section")
        assert "#" not in result

    def test_lowercases_host(self):
        result = NormalizationService.normalize_website("HTTPS://Example.COM/")
        assert "example.com" in result

    def test_none_returns_none(self):
        assert NormalizationService.normalize_website(None) is None

    def test_invalid_returns_none(self):
        assert NormalizationService.normalize_website("not a url!") is None


class TestNormalizeName:
    def test_strips_inc(self):
        assert NormalizationService.normalize_company_name("Acme Inc.") == "acme"

    def test_strips_llc(self):
        assert NormalizationService.normalize_company_name("Widgets LLC") == "widgets"

    def test_strips_ltd(self):
        assert NormalizationService.normalize_company_name("Global Ltd") == "global"

    def test_strips_corp(self):
        assert NormalizationService.normalize_company_name("TechCorp Corp.") == "techcorp"

    def test_lowercase(self):
        assert NormalizationService.normalize_company_name("ACME") == "acme"

    def test_collapses_whitespace(self):
        assert NormalizationService.normalize_company_name("  Foo  Bar  ") == "foo bar"

    def test_none_returns_none(self):
        assert NormalizationService.normalize_company_name(None) is None

    def test_empty_returns_none(self):
        assert NormalizationService.normalize_company_name("   ") is None

    def test_multi_suffix(self):
        assert NormalizationService.normalize_company_name("Foo Corp. Inc.") == "foo"

    def test_preserves_words_without_suffix(self):
        assert NormalizationService.normalize_company_name("Stripe") == "stripe"


class TestNormalizePhone:
    def test_strips_formatting(self):
        result = NormalizationService.normalize_phone("(800) 555-1234")
        assert result == "8005551234"

    def test_preserves_plus(self):
        result = NormalizationService.normalize_phone("+44 20 7946 0958")
        assert result == "+442079460958"

    def test_none_returns_none(self):
        assert NormalizationService.normalize_phone(None) is None

    def test_too_short_returns_none(self):
        assert NormalizationService.normalize_phone("123") is None

    def test_too_long_returns_none(self):
        assert NormalizationService.normalize_phone("1" * 20) is None


class TestNormalizeSocial:
    def test_linkedin_company_url(self):
        url = "https://www.linkedin.com/company/stripe"
        result = NormalizationService.normalize_social_url("linkedin", url)
        assert result == "https://www.linkedin.com/company/stripe/"

    def test_linkedin_company_slug_only(self):
        url = "linkedin.com/company/OPENAI"
        result = NormalizationService.normalize_social_url("linkedin", url)
        assert "openai" in result

    def test_linkedin_in_url(self):
        url = "https://www.linkedin.com/in/johndoe"
        result = NormalizationService.normalize_social_url("linkedin", url)
        assert result == "https://www.linkedin.com/in/johndoe/"

    def test_unknown_platform_returns_lowercased(self):
        url = "https://Twitter.com/TestUser"
        result = NormalizationService.normalize_social_url("twitter", url)
        assert result == "https://twitter.com/testuser"

    def test_none_returns_none(self):
        assert NormalizationService.normalize_social_url("linkedin", None) is None


# ═════════════════════════════════════════════════════════════════════════════
# II. ParsePersistenceService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestParsePersistenceService:
    def test_persist_single_candidate(self, db):
        c = _candidate(name="Example Co", domain="example.co")
        parsed = ParsePersistenceService.persist_candidates(
            db, [c], source_id="test_src"
        )
        assert len(parsed) == 1
        row = parsed[0]
        assert row.raw_name == "Example Co"
        assert row.raw_domain == "example.co"
        assert row.merge_status == MergeStatus.PENDING.value

    def test_persist_preserves_raw_values(self, db):
        c = _candidate(
            name="Acme Corp.",
            domain="ACME.COM",
            country="US",
            email="hello@acme.com",
        )
        parsed = ParsePersistenceService.persist_candidates(
            db, [c], source_id="test_src"
        )
        row = parsed[0]
        # Raw values must be unchanged
        assert row.raw_name == "Acme Corp."
        assert row.raw_domain == "ACME.COM"
        assert row.raw_email == "hello@acme.com"

    def test_persist_creates_email_contact(self, db):
        c = _candidate(email="contact@example.com")
        parsed = ParsePersistenceService.persist_candidates(
            db, [c], source_id="test_src"
        )
        row = parsed[0]
        # Reload to get contacts
        db.expire(row)
        row = db.query(ParsedCompany).filter(ParsedCompany.id == row.id).first()
        email_contacts = [x for x in row.contacts if x.contact_type == "email"]
        assert len(email_contacts) == 1
        assert email_contacts[0].raw_value == "contact@example.com"

    def test_persist_creates_phone_contact(self, db):
        c = _candidate(phone="+1 800 555 0100")
        parsed = ParsePersistenceService.persist_candidates(
            db, [c], source_id="test_src"
        )
        row = db.query(ParsedCompany).filter(ParsedCompany.id == parsed[0].id).first()
        phone_contacts = [x for x in row.contacts if x.contact_type == "phone"]
        assert len(phone_contacts) == 1

    def test_persist_creates_linkedin_social(self, db):
        c = _candidate(linkedin="https://linkedin.com/company/testco")
        parsed = ParsePersistenceService.persist_candidates(
            db, [c], source_id="test_src"
        )
        row = db.query(ParsedCompany).filter(ParsedCompany.id == parsed[0].id).first()
        linkedin = [s for s in row.socials if s.platform == "linkedin"]
        assert len(linkedin) == 1

    def test_persist_idempotent_same_external_id(self, db):
        """Same external_id + job_source_id → returns existing, no duplicate."""
        js_id = str(uuid.uuid4())
        record_id = "ext_001"
        c = _candidate(name="Foo", domain="foo.com", record_id=record_id)
        c2 = _candidate(name="Foo", domain="foo.com", record_id=record_id)

        r1 = ParsePersistenceService.persist_candidates(
            db, [c], source_id="s", discovery_job_source_id=js_id
        )
        r2 = ParsePersistenceService.persist_candidates(
            db, [c2], source_id="s", discovery_job_source_id=js_id
        )

        assert len(r1) == len(r2) == 1
        assert r1[0].id == r2[0].id  # same row returned

    def test_persist_source_rank_ascending(self, db):
        candidates = [_candidate(name=f"Co {i}") for i in range(3)]
        parsed = ParsePersistenceService.persist_candidates(
            db, candidates, source_id="test_src"
        )
        ranks = [p.source_rank for p in parsed]
        assert ranks == [0, 1, 2]

    def test_persist_multiple_candidates(self, db):
        candidates = [_candidate(name=f"Company {i}", domain=f"c{i}.com") for i in range(5)]
        parsed = ParsePersistenceService.persist_candidates(
            db, candidates, source_id="test_src"
        )
        assert len(parsed) == 5

    def test_normalize_parsed_company_sets_norm_fields(self, db):
        pc = _parsed_company(db, raw_name="Widgets LLC", raw_domain="WIDGETS.COM")
        NormalizationService.normalize_parsed_company(None, pc)
        assert pc.norm_name == "widgets"
        assert pc.norm_domain == "widgets.com"

    def test_normalize_parsed_company_no_domain_fallback_website(self, db):
        pc = ParsedCompany(
            source_id="test",
            raw_name="No Domain Co",
            raw_domain=None,
            raw_website="https://nodomain.co/about",
        )
        db.add(pc)
        db.flush()
        NormalizationService.normalize_parsed_company(None, pc)
        assert pc.norm_domain == "nodomain.co"


# ═════════════════════════════════════════════════════════════════════════════
# III. CanonicalMatchService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestCanonicalMatchService:
    def test_exact_domain_match(self, db):
        _company(db, domain="exactmatch.com")
        pc = _parsed_company(db, raw_domain="exactmatch.com", norm_domain="exactmatch.com")
        result = CanonicalMatchService.find_match(db, pc)
        assert result.matched is True
        assert result.match_type == MatchType.EXACT_DOMAIN
        assert result.confidence >= 0.95

    def test_exact_domain_match_case_insensitive(self, db):
        _company(db, domain="casematch.com")
        pc = _parsed_company(
            db, raw_domain="CASEMATCH.COM",
            norm_domain=NormalizationService.normalize_domain("CASEMATCH.COM"),
        )
        result = CanonicalMatchService.find_match(db, pc)
        assert result.matched is True

    def test_name_country_match(self, db):
        _company(db, name="Stripe Inc", domain=None, country="US")
        pc = ParsedCompany(
            source_id="test",
            raw_name="Stripe Inc",
            raw_country="US",
            norm_name="stripe",
            norm_domain=None,
        )
        db.add(pc)
        db.flush()
        result = CanonicalMatchService.find_match(db, pc)
        assert result.matched is True
        assert result.match_type == MatchType.NAME_COUNTRY

    def test_no_match_unknown_domain(self, db):
        pc = _parsed_company(
            db, raw_domain="completely-unknown-xyz.com",
            norm_domain="completely-unknown-xyz.com",
            raw_name="Unknown Corp",
            norm_name="unknown",
        )
        result = CanonicalMatchService.find_match(db, pc)
        assert result.matched is False
        assert result.match_type == MatchType.NO_MATCH

    def test_ambiguous_name_no_match(self, db):
        """Two companies with same name → no match returned (ambiguous)."""
        unique_name = f"Duplicate Corp {uuid.uuid4().hex[:4]}"
        _company(db, name=unique_name, domain=None, country="US")
        _company(db, name=unique_name, domain=None, country="US")
        pc = ParsedCompany(
            source_id="test",
            raw_name=unique_name,
            raw_country="US",
            norm_name=NormalizationService.normalize_company_name(unique_name),
            norm_domain=None,
        )
        db.add(pc)
        db.flush()
        result = CanonicalMatchService.find_match(db, pc)
        assert result.matched is False  # ambiguous → no match

    def test_domain_takes_priority_over_name(self, db):
        """When both domain and name could match, domain wins (higher confidence)."""
        existing = _company(db, name="Different Name", domain="domainpriority.io")
        pc = _parsed_company(
            db,
            raw_domain="domainpriority.io",
            norm_domain="domainpriority.io",
            raw_name="Totally Different Name Corp",
            norm_name="totally different name",
        )
        result = CanonicalMatchService.find_match(db, pc)
        assert result.matched is True
        assert result.match_type == MatchType.EXACT_DOMAIN
        assert result.company_id == existing.id


# ═════════════════════════════════════════════════════════════════════════════
# IV. CanonicalMergeService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestCanonicalMergeServiceCreate:
    def test_creates_new_company_when_no_match(self, db):
        from app.discovery.merge.matcher import MatchResult, MatchType
        pc = _parsed_company(
            db, raw_name="Brand New Corp", raw_domain="brandnew.io",
            norm_domain="brandnew.io", norm_name="brand new",
        )
        match = MatchResult(matched=False, company_id=None,
                            match_type=MatchType.NO_MATCH, confidence=0.0)

        company = CanonicalMergeService.merge_or_create(db, pc, match)

        assert company.id is not None
        assert company.name == "Brand New Corp"
        assert company.domain == "brandnew.io"
        assert company.status == "discovered"

    def test_new_company_merge_status_created(self, db):
        from app.discovery.merge.matcher import MatchResult, MatchType
        pc = _parsed_company(db, raw_name="Another Corp", raw_domain="another.io",
                             norm_domain="another.io")
        match = MatchResult(matched=False, company_id=None,
                            match_type=MatchType.NO_MATCH, confidence=0.0)
        CanonicalMergeService.merge_or_create(db, pc, match)
        assert pc.canonical_company_id is not None
        assert pc.merge_status in (MergeStatus.CREATED.value,)

    def test_creates_provenance_for_new_company(self, db):
        from app.discovery.merge.matcher import MatchResult, MatchType
        pc = _parsed_company(db, raw_name="Prov Co", raw_domain="prov.io",
                             norm_domain="prov.io", norm_name="prov")
        match = MatchResult(matched=False, company_id=None,
                            match_type=MatchType.NO_MATCH, confidence=0.0)
        company = CanonicalMergeService.merge_or_create(db, pc, match)

        provenance = (
            db.query(FieldProvenance)
            .filter(FieldProvenance.company_id == company.id)
            .all()
        )
        assert len(provenance) > 0
        field_names = {p.field_name for p in provenance}
        assert "name" in field_names
        assert "domain" in field_names


class TestCanonicalMergeServiceUpdate:
    def test_fills_empty_fields(self, db):
        from app.discovery.merge.matcher import MatchResult, MatchType
        existing = _company(db, name="Acme", domain="fillme.com", country=None)

        pc = _parsed_company(
            db, raw_name="Acme",
            raw_domain="fillme.com",
            norm_domain="fillme.com",
            raw_country="DE",
        )
        pc.raw_country = "DE"

        match = MatchResult(matched=True, company_id=existing.id,
                            match_type=MatchType.EXACT_DOMAIN, confidence=0.98)
        CanonicalMergeService.merge_or_create(db, pc, match)

        db.refresh(existing)
        assert existing.country == "DE"

    def test_does_not_overwrite_existing_fields(self, db):
        from app.discovery.merge.matcher import MatchResult, MatchType
        existing = _company(db, name="Keep This Name", domain="keepname.com")

        pc = _parsed_company(
            db, raw_name="Different Name", raw_domain="keepname.com",
            norm_domain="keepname.com",
        )

        match = MatchResult(matched=True, company_id=existing.id,
                            match_type=MatchType.EXACT_DOMAIN, confidence=0.98)
        CanonicalMergeService.merge_or_create(db, pc, match)

        db.refresh(existing)
        assert existing.name == "Keep This Name"

    def test_idempotent_reprocessing(self, db):
        """Same parsed company reprocessed does not duplicate provenance."""
        from app.discovery.merge.matcher import MatchResult, MatchType
        pc = _parsed_company(
            db, raw_name="Idempotent Co", raw_domain="idempotent.io",
            norm_domain="idempotent.io",
        )
        match = MatchResult(matched=False, company_id=None,
                            match_type=MatchType.NO_MATCH, confidence=0.0)

        # Run merge twice — idempotent guard on ParsedCompany status should prevent
        # duplicate provenance on same parsed_company_id
        company = CanonicalMergeService.merge_or_create(db, pc, match)
        prov_count_before = (
            db.query(FieldProvenance)
            .filter(FieldProvenance.company_id == company.id,
                    FieldProvenance.parsed_company_id == str(pc.id))
            .count()
        )

        # Second run: same pc (already has canonical_company_id set)
        pc.merge_status = MergeStatus.PENDING.value  # force re-run
        CanonicalMergeService.merge_or_create(db, pc, match)
        prov_count_after = (
            db.query(FieldProvenance)
            .filter(FieldProvenance.company_id == company.id,
                    FieldProvenance.parsed_company_id == str(pc.id))
            .count()
        )

        assert prov_count_after == prov_count_before  # no duplicates

    def test_provenance_type_skipped_for_existing_fields(self, db):
        from app.discovery.merge.matcher import MatchResult, MatchType
        existing = _company(db, name="Already Has Name", domain="hasname.com")

        pc = _parsed_company(
            db, raw_name="New Name", raw_domain="hasname.com",
            norm_domain="hasname.com",
        )

        match = MatchResult(matched=True, company_id=existing.id,
                            match_type=MatchType.EXACT_DOMAIN, confidence=0.98)
        CanonicalMergeService.merge_or_create(db, pc, match)

        name_prov = (
            db.query(FieldProvenance)
            .filter(
                FieldProvenance.company_id == existing.id,
                FieldProvenance.field_name == "name",
                FieldProvenance.parsed_company_id == str(pc.id),
            )
            .first()
        )
        assert name_prov is not None
        assert name_prov.provenance_type == ProvenanceType.SKIPPED.value


# ═════════════════════════════════════════════════════════════════════════════
# V. Full Pipeline Integration
# ═════════════════════════════════════════════════════════════════════════════


class TestFullPipelineIntegration:
    def test_persist_normalize_match_create(self, db):
        """End-to-end: new company created from candidate."""
        js_id = str(uuid.uuid4())
        job_id = str(uuid.uuid4())
        record_id = f"pipeline_test_{uuid.uuid4().hex[:6]}"

        candidates = [
            _candidate(
                name="Pipeline Corp",
                domain="pipeline-test.io",
                website="https://pipeline-test.io",
                country="CA",
                record_id=record_id,
            )
        ]

        # 1. Persist
        parsed_companies = ParsePersistenceService.persist_candidates(
            db=db,
            candidates=candidates,
            source_id="pipeline_source",
            discovery_job_id=job_id,
            discovery_job_source_id=js_id,
        )
        assert len(parsed_companies) == 1
        pc = parsed_companies[0]
        assert pc.merge_status == MergeStatus.PENDING.value

        # 2. Normalize
        NormalizationService.normalize_parsed_company(None, pc)
        assert pc.norm_domain == "pipeline-test.io"
        assert pc.norm_name == "pipeline"

        # 3. Match
        match = CanonicalMatchService.find_match(db, pc)
        assert match.match_type == MatchType.NO_MATCH  # new domain

        # 4. Merge
        company = CanonicalMergeService.merge_or_create(db, pc, match, job_id, js_id)
        assert company.domain == "pipeline-test.io"
        assert company.name == "Pipeline Corp"
        assert pc.canonical_company_id == company.id

        # 5. Provenance
        provenance = (
            db.query(FieldProvenance)
            .filter(FieldProvenance.company_id == company.id)
            .all()
        )
        prov_fields = {p.field_name: p for p in provenance}
        assert "name" in prov_fields
        assert "domain" in prov_fields
        assert prov_fields["name"].provenance_type == ProvenanceType.CREATED.value

    def test_persist_normalize_match_existing(self, db):
        """End-to-end: existing company matched and updated."""
        existing = _company(db, name="Old Name", domain="update-me.com", country=None)

        js_id = str(uuid.uuid4())
        candidates = [
            _candidate(
                name="Old Name",
                domain="update-me.com",
                country="UK",
                record_id=str(uuid.uuid4()),
            )
        ]

        parsed_companies = ParsePersistenceService.persist_candidates(
            db, candidates, source_id="src", discovery_job_source_id=js_id
        )
        pc = parsed_companies[0]

        NormalizationService.normalize_parsed_company(None, pc)
        match = CanonicalMatchService.find_match(db, pc)

        assert match.matched is True
        assert match.company_id == existing.id

        company = CanonicalMergeService.merge_or_create(db, pc, match)
        db.refresh(existing)
        assert existing.country == "UK"
        assert pc.canonical_company_id == existing.id

    def test_parse_persist_multiple_sources_no_cross_contamination(self, db):
        """Two different job sources with same domain → separate ParsedCompany rows."""
        js1 = str(uuid.uuid4())
        js2 = str(uuid.uuid4())
        ext_id = f"shared_{uuid.uuid4().hex[:4]}"

        c1 = _candidate(name="Shared Co", domain="shared-co.net", record_id=ext_id)
        c2 = _candidate(name="Shared Co", domain="shared-co.net", record_id=ext_id)

        r1 = ParsePersistenceService.persist_candidates(
            db, [c1], source_id="s1", discovery_job_source_id=js1
        )
        r2 = ParsePersistenceService.persist_candidates(
            db, [c2], source_id="s2", discovery_job_source_id=js2
        )

        # Different job sources → different ParsedCompany rows
        assert r1[0].id != r2[0].id


# ═════════════════════════════════════════════════════════════════════════════
# VI. Celery Task Routing
# ═════════════════════════════════════════════════════════════════════════════


class TestMergeTaskRouting:
    def test_normalize_and_merge_task_name(self):
        from app.discovery.merge.tasks import normalize_and_merge_parsed_company
        assert normalize_and_merge_parsed_company.name == "merge.normalize_and_merge_parsed_company"

    def test_normalize_and_merge_task_queue(self):
        from app.discovery.merge.tasks import normalize_and_merge_parsed_company
        assert normalize_and_merge_parsed_company.queue == "normalize"

    def test_persist_parsed_candidates_task_name(self):
        from app.discovery.merge.tasks import persist_parsed_candidates_task
        assert persist_parsed_candidates_task.name == "merge.persist_parsed_candidates"

    def test_celery_routes_include_merge_tasks(self):
        from app.workers.celery_app import celery_app
        routes = celery_app.conf.task_routes
        assert "merge.normalize_and_merge_parsed_company" in routes
        assert routes["merge.normalize_and_merge_parsed_company"]["queue"] == "normalize"

    def test_celery_includes_merge_module(self):
        from app.workers.celery_app import celery_app
        includes = celery_app.conf.include
        assert "app.discovery.merge.tasks" in includes
