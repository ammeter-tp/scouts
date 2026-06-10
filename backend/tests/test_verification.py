"""
Verification Layer — Test Suite

Covers:
- EmailVerificationService: syntax, domain, invalid paths, disposable, role
- PhoneVerificationService: format, normalization, invalid
- SocialVerificationService: platform detection, URL normalization, slug extraction
- Confidence model: email, phone, social scoring
- VerificationSummaryService: aggregation, upsert, score computation
- Idempotency: repeated verification returns cached result
- Celery task routing and naming

Test infrastructure:
- SQLite in-memory DB
- No live DNS / HTTP calls (services degrade gracefully)
- phonenumbers library tested if available
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Generator

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from app.db.base import Base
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


def _company(db, name="Test Corp", domain="testcorp.example"):
    c = Company(name=name, domain=domain, status="discovered")
    db.add(c)
    db.flush()
    return c


def _parsed_contact(db, raw_value="test@example.com", contact_type="email", pc_id=None):
    from app.discovery.parse.models import ParsedContact
    c = ParsedContact(
        parsed_company_id=pc_id or str(uuid.uuid4()),
        contact_type=contact_type,
        raw_value=raw_value,
    )
    db.add(c)
    db.flush()
    return c


def _parsed_social(db, platform="linkedin", raw_url="https://linkedin.com/company/test", pc_id=None):
    from app.discovery.parse.models import ParsedSocial
    s = ParsedSocial(
        parsed_company_id=pc_id or str(uuid.uuid4()),
        platform=platform,
        raw_url=raw_url,
    )
    db.add(s)
    db.flush()
    return s


# ═════════════════════════════════════════════════════════════════════════════
# I. Confidence Model Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestEmailConfidence:
    def test_invalid_syntax_zero(self):
        from app.discovery.verification.confidence import compute_email_confidence
        score = compute_email_confidence(
            syntax_valid=False, domain_valid=None,
            mx_present=None, catch_all_risk=None,
            disposable_domain=None, role_account=None,
        )
        assert score == 0.0

    def test_syntax_only_low(self):
        from app.discovery.verification.confidence import compute_email_confidence
        score = compute_email_confidence(
            syntax_valid=True, domain_valid=False,
            mx_present=None, catch_all_risk=None,
            disposable_domain=None, role_account=None,
        )
        assert 0.1 <= score <= 0.5

    def test_domain_valid_medium(self):
        from app.discovery.verification.confidence import compute_email_confidence
        score = compute_email_confidence(
            syntax_valid=True, domain_valid=True,
            mx_present=None, catch_all_risk=None,
            disposable_domain=None, role_account=None,
        )
        assert 0.4 <= score <= 0.7

    def test_mx_present_high(self):
        from app.discovery.verification.confidence import compute_email_confidence
        score = compute_email_confidence(
            syntax_valid=True, domain_valid=True,
            mx_present=True, catch_all_risk=None,
            disposable_domain=None, role_account=None,
        )
        assert score >= 0.7

    def test_disposable_reduces_score(self):
        from app.discovery.verification.confidence import compute_email_confidence
        base = compute_email_confidence(
            syntax_valid=True, domain_valid=True, mx_present=True,
            catch_all_risk=None, disposable_domain=None, role_account=None,
        )
        penalized = compute_email_confidence(
            syntax_valid=True, domain_valid=True, mx_present=True,
            catch_all_risk=None, disposable_domain=True, role_account=None,
        )
        assert penalized < base

    def test_score_clamped_to_one(self):
        from app.discovery.verification.confidence import compute_email_confidence
        score = compute_email_confidence(
            syntax_valid=True, domain_valid=True,
            mx_present=True, catch_all_risk=False,
            disposable_domain=False, role_account=False,
        )
        assert 0.0 <= score <= 1.0

    def test_score_never_negative(self):
        from app.discovery.verification.confidence import compute_email_confidence
        score = compute_email_confidence(
            syntax_valid=True, domain_valid=True, mx_present=True,
            catch_all_risk=True, disposable_domain=True, role_account=True,
        )
        assert score >= 0.0


class TestPhoneConfidence:
    def test_invalid_format_zero(self):
        from app.discovery.verification.confidence import compute_phone_confidence
        score = compute_phone_confidence(
            format_valid=False, phonenumbers_valid=None,
            has_country_code=None, number_type=None,
        )
        assert score == 0.0

    def test_format_valid_medium(self):
        from app.discovery.verification.confidence import compute_phone_confidence
        score = compute_phone_confidence(
            format_valid=True, phonenumbers_valid=False,
            has_country_code=False, number_type=None,
        )
        assert 0.2 <= score <= 0.6

    def test_valid_number_high(self):
        from app.discovery.verification.confidence import compute_phone_confidence
        score = compute_phone_confidence(
            format_valid=True, phonenumbers_valid=True,
            has_country_code=True, number_type="mobile",
        )
        assert score >= 0.7

    def test_voip_type_reduces_score(self):
        from app.discovery.verification.confidence import compute_phone_confidence
        mobile_score = compute_phone_confidence(
            format_valid=True, phonenumbers_valid=True,
            has_country_code=True, number_type="mobile",
        )
        voip_score = compute_phone_confidence(
            format_valid=True, phonenumbers_valid=True,
            has_country_code=True, number_type="voip",
        )
        assert voip_score < mobile_score


class TestSocialConfidence:
    def test_invalid_url_zero(self):
        from app.discovery.verification.confidence import compute_social_confidence
        score = compute_social_confidence(
            url_valid=False, platform_match=None,
            slug_extracted=None, reachable=None,
        )
        assert score == 0.0

    def test_url_valid_low(self):
        from app.discovery.verification.confidence import compute_social_confidence
        score = compute_social_confidence(
            url_valid=True, platform_match=False,
            slug_extracted=False, reachable=None,
        )
        assert 0.1 <= score <= 0.4

    def test_platform_match_medium(self):
        from app.discovery.verification.confidence import compute_social_confidence
        score = compute_social_confidence(
            url_valid=True, platform_match=True,
            slug_extracted=False, reachable=None,
        )
        assert 0.4 <= score <= 0.7

    def test_slug_and_platform_high(self):
        from app.discovery.verification.confidence import compute_social_confidence
        score = compute_social_confidence(
            url_valid=True, platform_match=True,
            slug_extracted=True, reachable=None,
        )
        assert score >= 0.6


class TestVerificationScore:
    def test_no_signals_zero(self):
        from app.discovery.verification.confidence import compute_verification_score
        score = compute_verification_score(None, None, None)
        assert score == 0.0

    def test_weights_sum_to_one(self):
        from app.discovery.verification.confidence import compute_verification_score
        score = compute_verification_score(1.0, 1.0, 1.0)
        assert score == 1.0

    def test_email_dominant(self):
        from app.discovery.verification.confidence import compute_verification_score
        email_only = compute_verification_score(1.0, 0.0, 0.0)
        phone_only = compute_verification_score(0.0, 1.0, 0.0)
        assert email_only > phone_only


# ═════════════════════════════════════════════════════════════════════════════
# II. EmailVerificationService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestEmailVerificationService:
    def test_valid_email_syntax(self, db):
        from app.discovery.verification.email import EmailVerificationService
        from app.discovery.verification.models import EmailVerificationStatus
        result = EmailVerificationService.verify(db, "user@example.com")
        # At minimum syntax should pass; MX depends on DNS availability
        assert result.syntax_valid is True
        assert result.status != EmailVerificationStatus.INVALID.value
        assert result.confidence > 0.0

    def test_invalid_email_syntax(self, db):
        from app.discovery.verification.email import EmailVerificationService
        from app.discovery.verification.models import EmailVerificationStatus
        result = EmailVerificationService.verify(db, "not-an-email")
        assert result.status == EmailVerificationStatus.INVALID.value
        assert result.syntax_valid is False
        assert result.confidence == 0.0

    def test_invalid_email_no_at(self, db):
        from app.discovery.verification.email import EmailVerificationService
        from app.discovery.verification.models import EmailVerificationStatus
        result = EmailVerificationService.verify(db, "bademaildomain.com")
        assert result.status == EmailVerificationStatus.INVALID.value
        assert result.confidence == 0.0

    def test_empty_email(self, db):
        from app.discovery.verification.email import EmailVerificationService
        from app.discovery.verification.models import EmailVerificationStatus
        result = EmailVerificationService.verify(db, "")
        assert result.status == EmailVerificationStatus.INVALID.value

    def test_disposable_email_flagged(self, db):
        from app.discovery.verification.email import EmailVerificationService
        from app.discovery.verification.models import EmailVerificationStatus
        result = EmailVerificationService.verify(db, "temp@mailinator.com")
        # Should be RISKY (disposable domain) or at minimum flagged
        assert result.disposable_domain is True
        assert result.status in (
            EmailVerificationStatus.RISKY.value,
            EmailVerificationStatus.DOMAIN_VALID.value,  # if no DNS
        )

    def test_role_account_flagged(self, db):
        from app.discovery.verification.email import EmailVerificationService
        result = EmailVerificationService.verify(db, "admin@example.com")
        assert result.role_account is True

    def test_normalized_value_lowercase(self, db):
        from app.discovery.verification.email import EmailVerificationService
        result = EmailVerificationService.verify(db, "User@EXAMPLE.COM")
        if result.normalized_value:
            assert result.normalized_value == result.normalized_value.lower()

    def test_idempotent_same_contact(self, db):
        from app.discovery.verification.email import EmailVerificationService
        contact = _parsed_contact(db, "idempotent@example.com", "email")
        r1 = EmailVerificationService.verify(db, "idempotent@example.com",
                                             parsed_contact_id=str(contact.id))
        r2 = EmailVerificationService.verify(db, "idempotent@example.com",
                                             parsed_contact_id=str(contact.id))
        assert r1.id == r2.id  # same row returned

    def test_persists_to_db(self, db):
        from app.discovery.verification.email import EmailVerificationService
        from app.discovery.verification.models import EmailVerification
        contact = _parsed_contact(db, f"persist_{uuid.uuid4().hex[:6]}@test.com", "email")
        result = EmailVerificationService.verify(
            db, contact.raw_value, parsed_contact_id=str(contact.id)
        )
        stored = db.query(EmailVerification).filter(
            EmailVerification.id == str(result.id)
        ).first()
        assert stored is not None
        assert stored.target_value == contact.raw_value

    def test_force_recheck_updates_row(self, db):
        from app.discovery.verification.email import EmailVerificationService
        contact = _parsed_contact(db, f"recheck_{uuid.uuid4().hex[:6]}@test.com", "email")
        r1 = EmailVerificationService.verify(
            db, contact.raw_value, parsed_contact_id=str(contact.id)
        )
        r2 = EmailVerificationService.verify(
            db, contact.raw_value, parsed_contact_id=str(contact.id),
            force_recheck=True,
        )
        # Should be same row (upserted), not a new one
        assert r1.id == r2.id

    def test_expires_at_set_for_valid(self, db):
        from app.discovery.verification.email import EmailVerificationService
        result = EmailVerificationService.verify(db, "expires@example.com")
        # expires_at should be set (regardless of VALID/DOMAIN_VALID/INVALID status)
        assert result.expires_at is not None


# ═════════════════════════════════════════════════════════════════════════════
# III. PhoneVerificationService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestPhoneVerificationService:
    def test_valid_us_phone(self, db):
        from app.discovery.verification.phone import PhoneVerificationService
        from app.discovery.verification.models import PhoneVerificationStatus
        result = PhoneVerificationService.verify(db, "+12025551234")
        # Must at least recognize format
        assert result.format_valid is True
        assert result.status != PhoneVerificationStatus.UNVERIFIED.value

    def test_invalid_phone_too_short(self, db):
        from app.discovery.verification.phone import PhoneVerificationService
        from app.discovery.verification.models import PhoneVerificationStatus
        result = PhoneVerificationService.verify(db, "123")
        assert result.status == PhoneVerificationStatus.INVALID.value
        assert result.confidence == 0.0

    def test_invalid_phone_empty(self, db):
        from app.discovery.verification.phone import PhoneVerificationService
        from app.discovery.verification.models import PhoneVerificationStatus
        result = PhoneVerificationService.verify(db, "")
        assert result.status == PhoneVerificationStatus.INVALID.value

    def test_e164_normalized(self, db):
        from app.discovery.verification.phone import PhoneVerificationService, _PHONENUMBERS_AVAILABLE
        if not _PHONENUMBERS_AVAILABLE:
            pytest.skip("phonenumbers not installed")
        result = PhoneVerificationService.verify(db, "+1 (202) 555-1234")
        assert result.normalized_value == "+12025551234"

    def test_country_code_extracted(self, db):
        from app.discovery.verification.phone import PhoneVerificationService, _PHONENUMBERS_AVAILABLE
        if not _PHONENUMBERS_AVAILABLE:
            pytest.skip("phonenumbers not installed")
        result = PhoneVerificationService.verify(db, "+442079460958")
        assert result.country_code == "44"

    def test_idempotent_same_contact(self, db):
        from app.discovery.verification.phone import PhoneVerificationService
        contact = _parsed_contact(db, "+12025550100", "phone")
        r1 = PhoneVerificationService.verify(db, "+12025550100",
                                             parsed_contact_id=str(contact.id))
        r2 = PhoneVerificationService.verify(db, "+12025550100",
                                             parsed_contact_id=str(contact.id))
        assert r1.id == r2.id

    def test_persists_to_db(self, db):
        from app.discovery.verification.phone import PhoneVerificationService
        from app.discovery.verification.models import PhoneVerification
        contact = _parsed_contact(db, "+12025559876", "phone")
        result = PhoneVerificationService.verify(
            db, contact.raw_value, parsed_contact_id=str(contact.id)
        )
        stored = db.query(PhoneVerification).filter(
            PhoneVerification.id == str(result.id)
        ).first()
        assert stored is not None


# ═════════════════════════════════════════════════════════════════════════════
# IV. SocialVerificationService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestSocialVerificationService:
    def test_linkedin_company_valid(self, db):
        from app.discovery.verification.social import SocialVerificationService
        from app.discovery.verification.models import SocialVerificationStatus
        result = SocialVerificationService.verify(
            db, "linkedin", "https://www.linkedin.com/company/stripe"
        )
        assert result.platform_match is True
        assert result.company_match_hint == "stripe"
        assert result.status in (
            SocialVerificationStatus.VALID.value,
            SocialVerificationStatus.PLATFORM_MATCH.value,
        )
        assert result.confidence > 0.5

    def test_linkedin_without_slug(self, db):
        from app.discovery.verification.social import SocialVerificationService
        from app.discovery.verification.models import SocialVerificationStatus
        result = SocialVerificationService.verify(
            db, "linkedin", "https://www.linkedin.com/"
        )
        # No profile slug → PLATFORM_MATCH at best or URL_VALID
        assert result.status in (
            SocialVerificationStatus.URL_VALID.value,
            SocialVerificationStatus.PLATFORM_MATCH.value,
        )

    def test_twitter_url_valid(self, db):
        from app.discovery.verification.social import SocialVerificationService
        from app.discovery.verification.models import SocialVerificationStatus
        result = SocialVerificationService.verify(
            db, "twitter", "https://twitter.com/testuser"
        )
        assert result.platform_match is True
        assert result.company_match_hint == "testuser"

    def test_github_url_valid(self, db):
        from app.discovery.verification.social import SocialVerificationService
        result = SocialVerificationService.verify(
            db, "github", "https://github.com/testorg"
        )
        assert result.platform_match is True
        assert result.company_match_hint == "testorg"

    def test_wrong_platform_flagged(self, db):
        from app.discovery.verification.social import SocialVerificationService
        from app.discovery.verification.models import SocialVerificationStatus
        # Claim it's LinkedIn but URL is Twitter
        result = SocialVerificationService.verify(
            db, "linkedin", "https://twitter.com/someuser"
        )
        assert result.platform_match is False
        # Should detect mismatch
        assert result.status not in (
            SocialVerificationStatus.VALID.value,
            SocialVerificationStatus.PLATFORM_MATCH.value,
        )

    def test_invalid_url(self, db):
        from app.discovery.verification.social import SocialVerificationService
        from app.discovery.verification.models import SocialVerificationStatus
        result = SocialVerificationService.verify(
            db, "linkedin", "not a url"
        )
        assert result.status == SocialVerificationStatus.INVALID.value
        assert result.confidence == 0.0

    def test_empty_url_invalid(self, db):
        from app.discovery.verification.social import SocialVerificationService
        from app.discovery.verification.models import SocialVerificationStatus
        result = SocialVerificationService.verify(db, "linkedin", "")
        assert result.status == SocialVerificationStatus.INVALID.value

    def test_normalized_url_https(self, db):
        from app.discovery.verification.social import SocialVerificationService
        result = SocialVerificationService.verify(
            db, "github", "github.com/myorg"
        )
        if result.normalized_url:
            assert result.normalized_url.startswith("https://")

    def test_detect_platform_linkedin(self):
        from app.discovery.verification.social import SocialVerificationService
        assert SocialVerificationService.detect_platform(
            "https://linkedin.com/company/test"
        ) == "linkedin"

    def test_detect_platform_twitter_x(self):
        from app.discovery.verification.social import SocialVerificationService
        assert SocialVerificationService.detect_platform(
            "https://x.com/testuser"
        ) == "twitter"

    def test_detect_platform_unknown(self):
        from app.discovery.verification.social import SocialVerificationService
        assert SocialVerificationService.detect_platform(
            "https://randomsite.example/profile"
        ) == "unknown"

    def test_idempotent_same_social(self, db):
        from app.discovery.verification.social import SocialVerificationService
        social = _parsed_social(db, "linkedin", "https://linkedin.com/company/idempotent")
        r1 = SocialVerificationService.verify(
            db, "linkedin", social.raw_url, parsed_social_id=str(social.id)
        )
        r2 = SocialVerificationService.verify(
            db, "linkedin", social.raw_url, parsed_social_id=str(social.id)
        )
        assert r1.id == r2.id

    def test_linkedin_person_profile(self, db):
        from app.discovery.verification.social import SocialVerificationService
        result = SocialVerificationService.verify(
            db, "linkedin", "https://www.linkedin.com/in/johndoe"
        )
        assert result.platform_match is True
        assert result.company_match_hint == "johndoe"


# ═════════════════════════════════════════════════════════════════════════════
# V. VerificationSummaryService Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestVerificationSummaryService:
    def test_refresh_empty_company(self, db):
        from app.discovery.verification.summary import VerificationSummaryService
        company = _company(db, domain=f"empty_{uuid.uuid4().hex[:4]}.test")
        summary = VerificationSummaryService.refresh(db, company.id)
        assert summary.company_id == company.id
        assert summary.has_verified_email is False
        assert summary.has_verified_phone is False
        assert summary.has_valid_social is False
        assert summary.verification_score == 0.0

    def test_refresh_with_valid_email(self, db):
        from app.discovery.verification.models import EmailVerification, EmailVerificationStatus
        from app.discovery.verification.summary import VerificationSummaryService
        company = _company(db, domain=f"email_{uuid.uuid4().hex[:4]}.test")

        ev = EmailVerification(
            company_id=company.id,
            target_value="ceo@verified.example",
            normalized_value="ceo@verified.example",
            status=EmailVerificationStatus.VALID.value,
            confidence=0.85,
            syntax_valid=True,
            domain_valid=True,
            mx_present=True,
            checked_at=datetime.now(timezone.utc),
        )
        db.add(ev)
        db.flush()

        summary = VerificationSummaryService.refresh(db, company.id)
        assert summary.has_verified_email is True
        assert summary.verified_email_count == 1
        assert summary.best_email == "ceo@verified.example"
        assert summary.best_email_confidence == 0.85
        assert summary.verification_score > 0.0

    def test_refresh_with_valid_phone(self, db):
        from app.discovery.verification.models import PhoneVerification, PhoneVerificationStatus
        from app.discovery.verification.summary import VerificationSummaryService
        company = _company(db, domain=f"phone_{uuid.uuid4().hex[:4]}.test")

        pv = PhoneVerification(
            company_id=company.id,
            target_value="+12025551234",
            normalized_value="+12025551234",
            status=PhoneVerificationStatus.VALID.value,
            confidence=0.80,
            format_valid=True,
            checked_at=datetime.now(timezone.utc),
        )
        db.add(pv)
        db.flush()

        summary = VerificationSummaryService.refresh(db, company.id)
        assert summary.has_verified_phone is True
        assert summary.verified_phone_count == 1
        assert summary.best_phone == "+12025551234"

    def test_refresh_with_social(self, db):
        from app.discovery.verification.models import SocialVerification, SocialVerificationStatus
        from app.discovery.verification.summary import VerificationSummaryService
        company = _company(db, domain=f"social_{uuid.uuid4().hex[:4]}.test")

        sv = SocialVerification(
            company_id=company.id,
            platform="linkedin",
            target_url="https://linkedin.com/company/test",
            normalized_url="https://linkedin.com/company/test",
            status=SocialVerificationStatus.VALID.value,
            confidence=0.75,
            platform_match=True,
            checked_at=datetime.now(timezone.utc),
        )
        db.add(sv)
        db.flush()

        summary = VerificationSummaryService.refresh(db, company.id)
        assert summary.has_valid_social is True
        assert summary.verified_social_count == 1

    def test_refresh_idempotent(self, db):
        from app.discovery.verification.summary import VerificationSummaryService
        from app.discovery.verification.models import VerificationSummary
        company = _company(db, domain=f"idemp_{uuid.uuid4().hex[:4]}.test")

        s1 = VerificationSummaryService.refresh(db, company.id)
        s2 = VerificationSummaryService.refresh(db, company.id)
        # Should be same row, not duplicates
        assert s1.id == s2.id

        count = db.query(VerificationSummary).filter(
            VerificationSummary.company_id == company.id
        ).count()
        assert count == 1

    def test_get_returns_none_for_missing(self, db):
        from app.discovery.verification.summary import VerificationSummaryService
        result = VerificationSummaryService.get(db, company_id=999999)
        assert result is None

    def test_verification_score_increases_with_signals(self, db):
        from app.discovery.verification.models import (
            EmailVerification, EmailVerificationStatus,
            PhoneVerification, PhoneVerificationStatus,
        )
        from app.discovery.verification.summary import VerificationSummaryService
        company = _company(db, domain=f"score_{uuid.uuid4().hex[:4]}.test")

        s_before = VerificationSummaryService.refresh(db, company.id)
        score_before = s_before.verification_score

        ev = EmailVerification(
            company_id=company.id,
            target_value="contact@example.com",
            normalized_value="contact@example.com",
            status=EmailVerificationStatus.VALID.value,
            confidence=0.90,
            checked_at=datetime.now(timezone.utc),
        )
        db.add(ev)
        db.flush()

        s_after = VerificationSummaryService.refresh(db, company.id)
        assert s_after.verification_score > score_before


# ═════════════════════════════════════════════════════════════════════════════
# VI. Celery Task Routing
# ═════════════════════════════════════════════════════════════════════════════


class TestVerificationTaskRouting:
    def test_verify_email_task_name(self):
        from app.discovery.verification.tasks import verify_email_contact
        assert verify_email_contact.name == "verification.verify_email_contact"

    def test_verify_phone_task_name(self):
        from app.discovery.verification.tasks import verify_phone_contact
        assert verify_phone_contact.name == "verification.verify_phone_contact"

    def test_verify_social_task_name(self):
        from app.discovery.verification.tasks import verify_social_link
        assert verify_social_link.name == "verification.verify_social_link"

    def test_refresh_summary_task_name(self):
        from app.discovery.verification.tasks import refresh_verification_summary
        assert refresh_verification_summary.name == "verification.refresh_verification_summary"

    def test_dispatch_task_name(self):
        from app.discovery.verification.tasks import dispatch_verification_for_parsed_company
        assert dispatch_verification_for_parsed_company.name == (
            "verification.dispatch_verification_for_parsed_company"
        )

    def test_all_tasks_on_verification_queue(self):
        from app.discovery.verification.tasks import (
            verify_email_contact,
            verify_phone_contact,
            verify_social_link,
            refresh_verification_summary,
            dispatch_verification_for_parsed_company,
        )
        for task in [verify_email_contact, verify_phone_contact,
                     verify_social_link, refresh_verification_summary,
                     dispatch_verification_for_parsed_company]:
            assert task.queue == "verification", f"{task.name} not on verification queue"

    def test_celery_routes_include_verification(self):
        from app.workers.celery_app import celery_app
        routes = celery_app.conf.task_routes
        assert "verification.verify_email_contact" in routes
        assert "verification.verify_phone_contact" in routes
        assert "verification.verify_social_link" in routes
        assert "verification.refresh_verification_summary" in routes

    def test_celery_includes_verification_module(self):
        from app.workers.celery_app import celery_app
        includes = celery_app.conf.include
        assert "app.discovery.verification.tasks" in includes


# ═════════════════════════════════════════════════════════════════════════════
# VII. Integration: pipeline dispatch trigger
# ═════════════════════════════════════════════════════════════════════════════


class TestVerificationTriggerIntegration:
    def test_merge_tasks_import_dispatch_function(self):
        """Smoke test: merge/tasks.py can import _dispatch_verification."""
        from app.discovery.merge.tasks import _dispatch_verification
        assert callable(_dispatch_verification)

    def test_dispatch_verification_does_not_raise_on_error(self):
        """_dispatch_verification swallows errors so merge task never fails."""
        from app.discovery.merge.tasks import _dispatch_verification
        # Should not raise even with fake IDs (Celery not running)
        _dispatch_verification(
            parsed_company_id="fake-id",
            company_id=99999,
        )

    def test_verification_summary_model_importable(self):
        from app.discovery.verification.models import (
            EmailVerification, PhoneVerification,
            SocialVerification, VerificationSummary,
        )
        assert EmailVerification.__tablename__ == "email_verifications"
        assert PhoneVerification.__tablename__ == "phone_verifications"
        assert SocialVerification.__tablename__ == "social_verifications"
        assert VerificationSummary.__tablename__ == "verification_summaries"
