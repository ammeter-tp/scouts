"""
Verification Layer — Celery Tasks

Task topology:
  verify_email_contact(parsed_contact_id, company_id)
    → EmailVerificationService.verify()
    → refresh_verification_summary(company_id)

  verify_phone_contact(parsed_contact_id, company_id)
    → PhoneVerificationService.verify()
    → refresh_verification_summary(company_id)

  verify_social_link(parsed_social_id, company_id, platform, url)
    → SocialVerificationService.verify()
    → refresh_verification_summary(company_id)

  refresh_verification_summary(company_id)
    → VerificationSummaryService.refresh()

  dispatch_verification_for_parsed_company(parsed_company_id)
    → dispatch verify_email/phone/social per contact/social of the ParsedCompany
    → used as the single trigger from normalize_and_merge pipeline

Queue: verification
  - all tasks run on dedicated workers
  - never blocks discovery completion
  - bounded retries: 3 for transient, 0 for structural failures

Idempotency:
  - EmailVerificationService / PhoneVerificationService / SocialVerificationService
    check for existing non-expired results and skip re-running if already fresh
  - force_recheck=True bypasses the cache (not default)

Failure handling:
  - non-retryable (structural): INVALID result persisted, no exception propagated
  - transient (DNS timeout, HTTP error): Celery retry with countdown
  - service crash: acks_late=True so task is requeued on worker crash

Observability:
  - all decisions logged at INFO level
  - invalid/risky results logged at WARNING
  - TODO Phase 2: emit verification metrics (Prometheus/Datadog gauges)
"""
from __future__ import annotations

import logging
from typing import Any

from celery import Task

from app.core.queues import Q_VERIFICATION
from app.core.task_bases import BaseVerificationTask
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


# ── verify_email_contact ──────────────────────────────────────────────────────


@celery_app.task(
    name="verification.verify_email_contact",
    base=BaseVerificationTask,
    bind=True,
    acks_late=True,
    max_retries=3,
    default_retry_delay=20,
    queue=Q_VERIFICATION,
    time_limit=60,
    soft_time_limit=50,
)
def verify_email_contact(
    self: Task,
    parsed_contact_id: str,
    company_id: int | None = None,
    force_recheck: bool = False,
) -> dict[str, Any]:
    """
    Verify the email value in a ParsedContact row.
    Runs full local pipeline (syntax → domain → MX → heuristics).
    Updates EmailVerification and triggers summary refresh.
    """
    from app.db.session import SessionLocal
    from app.discovery.parse.models import ParsedContact
    from app.discovery.verification.email import EmailVerificationService

    db = SessionLocal()
    try:
        contact = db.query(ParsedContact).filter(
            ParsedContact.id == parsed_contact_id
        ).first()

        if not contact:
            logger.warning(
                "verify_email: parsed_contact=%s not found", parsed_contact_id
            )
            return {"status": "error", "reason": "not_found"}

        target_email = contact.raw_value
        resolved_company_id = company_id

        # Resolve company_id from parsed_company if not provided
        if not resolved_company_id and contact.parsed_company_id:
            from app.discovery.parse.models import ParsedCompany
            pc = db.query(ParsedCompany).filter(
                ParsedCompany.id == contact.parsed_company_id
            ).first()
            if pc:
                resolved_company_id = pc.canonical_company_id

        logger.info(
            "verify_email_started: contact=%s email=%s company=%s",
            parsed_contact_id, target_email or "(none)",
            resolved_company_id or "(none)",
        )

        result = EmailVerificationService.verify(
            db=db,
            target_email=target_email,
            parsed_contact_id=parsed_contact_id,
            company_id=resolved_company_id,
            force_recheck=force_recheck,
        )
        db.commit()

        # Trigger summary refresh if company is known
        if resolved_company_id:
            refresh_verification_summary.apply_async(
                kwargs={"company_id": resolved_company_id},
                queue=Q_VERIFICATION,
                countdown=2,  # slight delay to batch concurrent updates
            )

        return {
            "status": "success",
            "parsed_contact_id": parsed_contact_id,
            "verification_status": result.status,
            "confidence": result.confidence,
        }

    except Exception as exc:
        db.rollback()
        logger.exception(
            "verify_email error: contact=%s error=%s", parsed_contact_id, exc
        )
        try:
            raise self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "failed", "reason": str(exc)}
    finally:
        db.close()


# ── verify_phone_contact ──────────────────────────────────────────────────────


@celery_app.task(
    name="verification.verify_phone_contact",
    bind=True,
    acks_late=True,
    max_retries=3,
    default_retry_delay=20,
    queue=Q_VERIFICATION,
    time_limit=30,
    soft_time_limit=25,
)
def verify_phone_contact(
    self: Task,
    parsed_contact_id: str,
    company_id: int | None = None,
    force_recheck: bool = False,
) -> dict[str, Any]:
    """
    Verify the phone value in a ParsedContact row.
    Phone validation is synchronous and library-based — low latency.
    """
    from app.db.session import SessionLocal
    from app.discovery.parse.models import ParsedContact
    from app.discovery.verification.phone import PhoneVerificationService

    db = SessionLocal()
    try:
        contact = db.query(ParsedContact).filter(
            ParsedContact.id == parsed_contact_id
        ).first()

        if not contact:
            logger.warning(
                "verify_phone: parsed_contact=%s not found", parsed_contact_id
            )
            return {"status": "error", "reason": "not_found"}

        target_phone = contact.raw_value
        resolved_company_id = company_id

        if not resolved_company_id and contact.parsed_company_id:
            from app.discovery.parse.models import ParsedCompany
            pc = db.query(ParsedCompany).filter(
                ParsedCompany.id == contact.parsed_company_id
            ).first()
            if pc:
                resolved_company_id = pc.canonical_company_id

        logger.info(
            "verify_phone_started: contact=%s phone=%s company=%s",
            parsed_contact_id, target_phone or "(none)",
            resolved_company_id or "(none)",
        )

        result = PhoneVerificationService.verify(
            db=db,
            target_phone=target_phone,
            parsed_contact_id=parsed_contact_id,
            company_id=resolved_company_id,
            force_recheck=force_recheck,
        )
        db.commit()

        if resolved_company_id:
            refresh_verification_summary.apply_async(
                kwargs={"company_id": resolved_company_id},
                queue=Q_VERIFICATION,
                countdown=2,
            )

        return {
            "status": "success",
            "parsed_contact_id": parsed_contact_id,
            "verification_status": result.status,
            "confidence": result.confidence,
        }

    except Exception as exc:
        db.rollback()
        logger.exception(
            "verify_phone error: contact=%s error=%s", parsed_contact_id, exc
        )
        try:
            raise self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "failed", "reason": str(exc)}
    finally:
        db.close()


# ── verify_social_link ────────────────────────────────────────────────────────


@celery_app.task(
    name="verification.verify_social_link",
    bind=True,
    acks_late=True,
    max_retries=3,
    default_retry_delay=20,
    queue=Q_VERIFICATION,
    time_limit=45,
    soft_time_limit=38,
)
def verify_social_link(
    self: Task,
    parsed_social_id: str,
    company_id: int | None = None,
    check_reachability: bool = False,
    force_recheck: bool = False,
) -> dict[str, Any]:
    """
    Verify the social URL in a ParsedSocial row.
    check_reachability=True performs an HTTP HEAD check (off by default).
    """
    from app.db.session import SessionLocal
    from app.discovery.parse.models import ParsedSocial
    from app.discovery.verification.social import SocialVerificationService

    db = SessionLocal()
    try:
        social = db.query(ParsedSocial).filter(
            ParsedSocial.id == parsed_social_id
        ).first()

        if not social:
            logger.warning(
                "verify_social: parsed_social=%s not found", parsed_social_id
            )
            return {"status": "error", "reason": "not_found"}

        resolved_company_id = company_id

        if not resolved_company_id and social.parsed_company_id:
            from app.discovery.parse.models import ParsedCompany
            pc = db.query(ParsedCompany).filter(
                ParsedCompany.id == social.parsed_company_id
            ).first()
            if pc:
                resolved_company_id = pc.canonical_company_id

        logger.info(
            "verify_social_started: social=%s platform=%s url=%s company=%s",
            parsed_social_id, social.platform,
            social.raw_url or "(none)", resolved_company_id or "(none)",
        )

        result = SocialVerificationService.verify(
            db=db,
            platform=social.platform,
            target_url=social.raw_url,
            parsed_social_id=parsed_social_id,
            company_id=resolved_company_id,
            check_reachability=check_reachability,
            force_recheck=force_recheck,
        )
        db.commit()

        if resolved_company_id:
            refresh_verification_summary.apply_async(
                kwargs={"company_id": resolved_company_id},
                queue=Q_VERIFICATION,
                countdown=2,
            )

        return {
            "status": "success",
            "parsed_social_id": parsed_social_id,
            "verification_status": result.status,
            "confidence": result.confidence,
        }

    except Exception as exc:
        db.rollback()
        logger.exception(
            "verify_social error: social=%s error=%s", parsed_social_id, exc
        )
        try:
            raise self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "failed", "reason": str(exc)}
    finally:
        db.close()


# ── refresh_verification_summary ──────────────────────────────────────────────


@celery_app.task(
    name="verification.refresh_verification_summary",
    bind=True,
    acks_late=True,
    max_retries=3,
    default_retry_delay=10,
    queue=Q_VERIFICATION,
    time_limit=30,
    soft_time_limit=25,
)
def refresh_verification_summary(
    self: Task,
    company_id: int,
) -> dict[str, Any]:
    """
    Rebuild VerificationSummary for a company from current verification results.
    Called automatically after each individual verification task completes.
    Safe to call multiple times (idempotent).
    """
    from app.db.session import SessionLocal
    from app.discovery.verification.summary import VerificationSummaryService

    db = SessionLocal()
    try:
        summary = VerificationSummaryService.refresh(db, company_id)
        db.commit()

        # ── Dispatch read model refresh (fire-and-forget) ─────────────────────
        _dispatch_read_model_refresh(company_id=company_id)

        return {
            "status": "success",
            "company_id": company_id,
            "verification_score": summary.verification_score,
            "has_verified_email": summary.has_verified_email,
            "has_verified_phone": summary.has_verified_phone,
            "has_valid_social": summary.has_valid_social,
        }

    except Exception as exc:
        db.rollback()
        logger.exception(
            "refresh_verification_summary error: company=%d error=%s",
            company_id, exc,
        )
        try:
            raise self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "failed", "reason": str(exc)}
    finally:
        db.close()


# ── dispatch_verification_for_parsed_company ──────────────────────────────────


@celery_app.task(
    name="verification.dispatch_verification_for_parsed_company",
    bind=True,
    acks_late=True,
    max_retries=2,
    default_retry_delay=10,
    queue=Q_VERIFICATION,
    time_limit=60,
    soft_time_limit=50,
)
def dispatch_verification_for_parsed_company(
    self: Task,
    parsed_company_id: str,
    company_id: int | None = None,
) -> dict[str, Any]:
    """
    Fan-out task: dispatch verification tasks for all contacts and socials
    belonging to a ParsedCompany.

    Called by normalize_and_merge_parsed_company after successful merge.
    Resolves canonical company_id from ParsedCompany if not provided.
    """
    from app.db.session import SessionLocal
    from app.discovery.parse.models import ParsedCompany, ParsedContact, ParsedSocial, ParsedContactType

    db = SessionLocal()
    try:
        # Resolve company_id
        resolved_company_id = company_id
        if not resolved_company_id:
            pc = db.query(ParsedCompany).filter(
                ParsedCompany.id == parsed_company_id
            ).first()
            if not pc:
                return {"status": "error", "reason": "parsed_company_not_found"}
            resolved_company_id = pc.canonical_company_id

        # Load contacts
        contacts = db.query(ParsedContact).filter(
            ParsedContact.parsed_company_id == parsed_company_id
        ).all()

        dispatched_email = 0
        dispatched_phone = 0

        for contact in contacts:
            if contact.contact_type == ParsedContactType.EMAIL.value:
                verify_email_contact.apply_async(
                    kwargs={
                        "parsed_contact_id": str(contact.id),
                        "company_id": resolved_company_id,
                    },
                    queue=Q_VERIFICATION,
                )
                dispatched_email += 1
                logger.debug(
                    "verification_dispatched: type=email contact=%s company=%s",
                    contact.id, resolved_company_id or "(none)",
                )

            elif contact.contact_type == ParsedContactType.PHONE.value:
                verify_phone_contact.apply_async(
                    kwargs={
                        "parsed_contact_id": str(contact.id),
                        "company_id": resolved_company_id,
                    },
                    queue=Q_VERIFICATION,
                )
                dispatched_phone += 1
                logger.debug(
                    "verification_dispatched: type=phone contact=%s company=%s",
                    contact.id, resolved_company_id or "(none)",
                )

        # Load socials
        socials = db.query(ParsedSocial).filter(
            ParsedSocial.parsed_company_id == parsed_company_id
        ).all()

        dispatched_social = 0
        for social in socials:
            verify_social_link.apply_async(
                kwargs={
                    "parsed_social_id": str(social.id),
                    "company_id": resolved_company_id,
                },
                queue=Q_VERIFICATION,
            )
            dispatched_social += 1
            logger.debug(
                "verification_dispatched: type=social social=%s platform=%s company=%s",
                social.id, social.platform, resolved_company_id or "(none)",
            )

        logger.info(
            "verification_fan_out: parsed=%s company=%s "
            "emails=%d phones=%d socials=%d",
            parsed_company_id, resolved_company_id or "(none)",
            dispatched_email, dispatched_phone, dispatched_social,
        )

        return {
            "status": "success",
            "parsed_company_id": parsed_company_id,
            "dispatched_email": dispatched_email,
            "dispatched_phone": dispatched_phone,
            "dispatched_social": dispatched_social,
        }

    except Exception as exc:
        logger.exception(
            "dispatch_verification error: parsed=%s error=%s",
            parsed_company_id, exc,
        )
        try:
            raise self.retry(exc=exc)
        except self.MaxRetriesExceededError:
            return {"status": "failed", "reason": str(exc)}
    finally:
        db.close()


# ── Internal helpers ──────────────────────────────────────────────────────────


def _dispatch_read_model_refresh(company_id: int) -> None:
    """
    Fire-and-forget: enqueue read model refresh after verification summary update.
    Never raises — isolated from main verification pipeline.
    """
    try:
        from app.read_models.tasks import dispatch_read_model_refresh
        dispatch_read_model_refresh(company_id)
        logger.debug(
            "read_model_refresh_queued_from_verification: company=%d", company_id
        )
    except Exception as exc:
        logger.error(
            "read_model_refresh_dispatch_failed: company=%d error=%s",
            company_id, exc,
        )
