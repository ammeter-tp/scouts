"""
Verification Summary Service

Computes and persists a per-company VerificationSummary by aggregating
email, phone, and social verification results.

This is the integration point for:
  - Scoring (consumes verification_score, has_verified_email, etc.)
  - Export (prefers verified contacts)
  - Read models (fast-access trust indicators)
  - Future governance / data quality dashboards

Design:
- One VerificationSummary row per company (upsert semantics)
- Rebuilt from scratch on every refresh — no incremental merging needed
- Safe to call multiple times; idempotent
- Does NOT run verification itself — only aggregates existing results

Usage:
  VerificationSummaryService.refresh(db, company_id=42)

TODO Phase 2: trigger summary refresh via Celery beat periodically
TODO Phase 2: emit change event when verification_score crosses threshold
TODO Phase 2: expose summary via company API endpoint
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.discovery.verification.confidence import compute_verification_score
from app.discovery.verification.models import (
    EmailVerification,
    EmailVerificationStatus,
    PhoneVerification,
    PhoneVerificationStatus,
    SocialVerification,
    SocialVerificationStatus,
    VerificationSummary,
)

logger = logging.getLogger(__name__)

# Statuses considered "verified" for summary counts
_VALID_EMAIL_STATUSES = frozenset({
    EmailVerificationStatus.VALID.value,
    EmailVerificationStatus.DOMAIN_VALID.value,
})
_VERIFIED_EMAIL_STATUSES = frozenset({
    EmailVerificationStatus.VALID.value,
})
_VALID_PHONE_STATUSES = frozenset({
    PhoneVerificationStatus.VALID.value,
})
_VALID_SOCIAL_STATUSES = frozenset({
    SocialVerificationStatus.VALID.value,
    SocialVerificationStatus.PLATFORM_MATCH.value,
})


class VerificationSummaryService:
    """
    Stateless summary aggregation service.
    All methods are classmethods — inject Session per call.
    """

    @classmethod
    def refresh(cls, db: Session, company_id: int) -> VerificationSummary:
        """
        Rebuild VerificationSummary for a company from current verification rows.

        Aggregation logic:
          best_email  → highest-confidence VALID email
          best_phone  → highest-confidence VALID phone
          has_valid_social → any social with VALID or PLATFORM_MATCH status
          verification_score → weighted sum of best confidences (see confidence.py)
          last_verified_at → most recent checked_at across all types

        Returns the upserted VerificationSummary row (flushed, not committed).
        """
        # ── Email aggregation ─────────────────────────────────────────────────
        email_rows = (
            db.query(EmailVerification)
            .filter(
                EmailVerification.company_id == company_id,
                EmailVerification.status.in_(_VALID_EMAIL_STATUSES),
            )
            .order_by(EmailVerification.confidence.desc())
            .all()
        )

        verified_emails = [
            r for r in email_rows
            if r.status in _VERIFIED_EMAIL_STATUSES
        ]
        best_email = email_rows[0] if email_rows else None
        verified_email_count = len(verified_emails)

        # ── Phone aggregation ─────────────────────────────────────────────────
        phone_rows = (
            db.query(PhoneVerification)
            .filter(
                PhoneVerification.company_id == company_id,
                PhoneVerification.status.in_(_VALID_PHONE_STATUSES),
            )
            .order_by(PhoneVerification.confidence.desc())
            .all()
        )

        best_phone = phone_rows[0] if phone_rows else None
        verified_phone_count = len(phone_rows)

        # ── Social aggregation ────────────────────────────────────────────────
        social_rows = (
            db.query(SocialVerification)
            .filter(
                SocialVerification.company_id == company_id,
                SocialVerification.status.in_(_VALID_SOCIAL_STATUSES),
            )
            .order_by(SocialVerification.confidence.desc())
            .all()
        )

        verified_social_count = len(social_rows)
        best_social = social_rows[0] if social_rows else None

        # ── Last verified_at (max checked_at across all types) ────────────────
        last_verified_at = cls._get_last_verified_at(
            db, company_id, best_email, best_phone, best_social
        )

        # ── Compute verification score ────────────────────────────────────────
        score = compute_verification_score(
            best_email_confidence=best_email.confidence if best_email else None,
            best_phone_confidence=best_phone.confidence if best_phone else None,
            best_social_confidence=best_social.confidence if best_social else None,
        )

        # ── Upsert summary ────────────────────────────────────────────────────
        summary = cls._upsert(
            db=db,
            company_id=company_id,
            has_verified_email=bool(verified_emails),
            verified_email_count=verified_email_count,
            best_email=best_email.normalized_value or best_email.target_value
                if best_email else None,
            best_email_confidence=best_email.confidence if best_email else None,
            has_verified_phone=bool(phone_rows),
            verified_phone_count=verified_phone_count,
            best_phone=best_phone.normalized_value or best_phone.target_value
                if best_phone else None,
            best_phone_confidence=best_phone.confidence if best_phone else None,
            has_valid_social=bool(social_rows),
            verified_social_count=verified_social_count,
            verification_score=score,
            last_verified_at=last_verified_at,
        )

        logger.info(
            "verification_summary_refreshed: company=%d score=%.3f "
            "emails=%d phones=%d socials=%d",
            company_id, score,
            verified_email_count, verified_phone_count, verified_social_count,
        )

        return summary

    @classmethod
    def get(cls, db: Session, company_id: int) -> VerificationSummary | None:
        """Return current summary for a company, or None if not yet built."""
        return (
            db.query(VerificationSummary)
            .filter(VerificationSummary.company_id == company_id)
            .first()
        )

    @classmethod
    def get_or_refresh(cls, db: Session, company_id: int) -> VerificationSummary:
        """Return existing summary or build a fresh one."""
        existing = cls.get(db, company_id)
        if existing:
            return existing
        return cls.refresh(db, company_id)

    # ── Helpers ───────────────────────────────────────────────────────────────

    @staticmethod
    def _get_last_verified_at(
        db: Session,
        company_id: int,
        best_email: Any,
        best_phone: Any,
        best_social: Any,
    ) -> datetime | None:
        timestamps = [
            r.checked_at for r in [best_email, best_phone, best_social]
            if r is not None and r.checked_at is not None
        ]
        if not timestamps:
            return None
        # Return the most recent
        return max(timestamps)

    @staticmethod
    def _upsert(
        db: Session,
        company_id: int,
        has_verified_email: bool,
        verified_email_count: int,
        best_email: str | None,
        best_email_confidence: float | None,
        has_verified_phone: bool,
        verified_phone_count: int,
        best_phone: str | None,
        best_phone_confidence: float | None,
        has_valid_social: bool,
        verified_social_count: int,
        verification_score: float,
        last_verified_at: datetime | None,
    ) -> VerificationSummary:
        now = datetime.now(timezone.utc)
        existing = (
            db.query(VerificationSummary)
            .filter(VerificationSummary.company_id == company_id)
            .first()
        )

        if existing:
            existing.has_verified_email = has_verified_email
            existing.verified_email_count = verified_email_count
            existing.best_email = best_email
            existing.best_email_confidence = best_email_confidence
            existing.has_verified_phone = has_verified_phone
            existing.verified_phone_count = verified_phone_count
            existing.best_phone = best_phone
            existing.best_phone_confidence = best_phone_confidence
            existing.has_valid_social = has_valid_social
            existing.verified_social_count = verified_social_count
            existing.verification_score = verification_score
            existing.last_verified_at = last_verified_at
            existing.updated_at = now
            return existing

        summary = VerificationSummary(
            company_id=company_id,
            has_verified_email=has_verified_email,
            verified_email_count=verified_email_count,
            best_email=best_email,
            best_email_confidence=best_email_confidence,
            has_verified_phone=has_verified_phone,
            verified_phone_count=verified_phone_count,
            best_phone=best_phone,
            best_phone_confidence=best_phone_confidence,
            has_valid_social=has_valid_social,
            verified_social_count=verified_social_count,
            verification_score=verification_score,
            last_verified_at=last_verified_at,
        )
        db.add(summary)
        db.flush()
        return summary
