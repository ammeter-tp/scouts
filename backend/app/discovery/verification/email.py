"""
Email Verification Service

Verifies email addresses through layered local checks:
  1. Syntax validation (RFC-compliant, via email-validator library)
  2. Domain extraction + format validation
  3. Disposable / role account heuristics
  4. DNS MX record check (via dnspython if available; graceful degradation)

No paid SMTP probing or mailbox verification provider is used.
Provider integration is pluggable via _check_provider() extension point.

Design:
- Stateless service — pass Session per call
- Idempotency: same (parsed_contact_id) → upsert-style update instead of new row
- Returns EmailVerification model row (persisted, not flushed — caller commits)
- Non-retryable failures (bad syntax) do NOT raise; they produce INVALID status
- Transient failures (DNS timeout) produce DOMAIN_VALID status + logged warning

Recheck semantics:
  - VALID results: expire after EMAIL_VALID_TTL_DAYS
  - DOMAIN_VALID results: expire after EMAIL_DOMAIN_TTL_DAYS
  - INVALID results: expire after EMAIL_INVALID_TTL_DAYS (allow future fix)
  - RISKY results: expire after EMAIL_RISKY_TTL_DAYS

TODO Phase 2: add provider-based verification (ZeroBounce, NeverBounce, etc.)
TODO Phase 2: catch-all domain detection via dummy probe
TODO Phase 2: confidence calibration using historical bounce rates
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select, update as sa_update
from sqlalchemy.orm import Session

from app.discovery.verification.confidence import compute_email_confidence
from app.discovery.verification.models import EmailVerification, EmailVerificationStatus

logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

EMAIL_VALID_TTL_DAYS = 30
EMAIL_DOMAIN_TTL_DAYS = 14
EMAIL_RISKY_TTL_DAYS = 7
EMAIL_INVALID_TTL_DAYS = 90   # re-check eventually in case domain comes back

# ── DNS availability ──────────────────────────────────────────────────────────

try:
    import dns.resolver
    import dns.exception

    _DNS_AVAILABLE = True
except ImportError:
    _DNS_AVAILABLE = False

# ── email-validator availability ──────────────────────────────────────────────

try:
    from email_validator import (
        EmailNotValidError,
        EmailSyntaxError,
        EmailUndeliverableError,
        validate_email,
    )
    _EMAIL_VALIDATOR_AVAILABLE = True
except ImportError:
    _EMAIL_VALIDATOR_AVAILABLE = False

# ── Disposable domain list ────────────────────────────────────────────────────
# Compact list of most common disposable email providers.
# TODO Phase 2: integrate full disposable-email-domains list from open dataset.

_DISPOSABLE_DOMAINS: frozenset[str] = frozenset({
    "mailinator.com", "guerrillamail.com", "guerrillamail.info",
    "guerrillamail.biz", "guerrillamail.de", "guerrillamail.net",
    "guerrillamail.org", "10minutemail.com", "10minutemail.net",
    "throwam.com", "throwam.net", "yopmail.com", "yopmail.fr",
    "maildrop.cc", "trashmail.com", "trashmail.me", "trashmail.net",
    "sharklasers.com", "guerrillamailblock.com", "grr.la", "spam4.me",
    "tempmail.com", "tempr.email", "dispostable.com", "fakeinbox.com",
    "mailnull.com", "crap.la", "spamgourmet.com", "spamgourmet.net",
    "spamgourmet.org", "spam.la", "bccto.me", "inboxbear.com",
    "discard.email", "spamevader.net", "getnada.com", "mailnesia.com",
    "mailnull.com", "owlpic.com", "byom.de", "clrmail.com",
})

# ── Role account prefixes ─────────────────────────────────────────────────────

_ROLE_PREFIXES: frozenset[str] = frozenset({
    "admin", "administrator", "webmaster", "postmaster", "hostmaster",
    "abuse", "security", "info", "support", "help", "contact",
    "noreply", "no-reply", "donotreply", "do-not-reply",
    "newsletter", "news", "marketing", "sales", "billing",
    "accounts", "hr", "jobs", "careers", "press", "media",
    "privacy", "legal", "compliance", "team",
})

# ── Syntax patterns ───────────────────────────────────────────────────────────

_DOMAIN_PART_RE = re.compile(r"^[a-zA-Z0-9]([a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?$")


# ── EmailVerificationService ──────────────────────────────────────────────────


class EmailVerificationService:
    """
    Stateless email verification service.
    All methods are classmethods — inject Session per call.
    """

    @classmethod
    def verify(
        cls,
        db: Session,
        target_email: str,
        parsed_contact_id: str | None = None,
        company_id: int | None = None,
        force_recheck: bool = False,
    ) -> EmailVerification:
        """
        Main entry point.

        Checks if a fresh verification already exists (idempotency).
        If found and not expired and not force_recheck → returns existing.
        Otherwise runs full verification and upserts the result.

        Returns EmailVerification row (flushed, not committed).
        """
        # ── Idempotency: find existing non-expired result ─────────────────────
        if parsed_contact_id and not force_recheck:
            existing = cls._find_existing(db, parsed_contact_id)
            if existing:
                logger.debug(
                    "email_verification_cached: contact=%s status=%s",
                    parsed_contact_id, existing.status,
                )
                return existing

        # ── Run verification pipeline ─────────────────────────────────────────
        result = cls._run_checks(target_email)

        now = datetime.now(timezone.utc)
        expires_at = cls._compute_expiry(result["status"], now)

        # ── Persist (upsert by parsed_contact_id) ─────────────────────────────
        row = cls._upsert(
            db=db,
            target_email=target_email,
            parsed_contact_id=parsed_contact_id,
            company_id=company_id,
            result=result,
            checked_at=now,
            expires_at=expires_at,
        )

        log_level = logging.WARNING if result["status"] in (
            EmailVerificationStatus.INVALID.value,
            EmailVerificationStatus.RISKY.value,
        ) else logging.INFO

        logger.log(
            log_level,
            "email_verified: contact=%s status=%s confidence=%.2f",
            parsed_contact_id or "(none)", result["status"], result["confidence"],
        )

        return row

    # ── Verification pipeline ─────────────────────────────────────────────────

    @classmethod
    def _run_checks(cls, raw_email: str) -> dict[str, Any]:
        """
        Run all local checks and produce a result dict.
        Never raises — all failures are captured as result states.
        """
        result: dict[str, Any] = {
            "normalized_value": None,
            "syntax_valid": False,
            "domain_valid": None,
            "mx_present": None,
            "catch_all_risk": None,
            "disposable_domain": None,
            "role_account": None,
            "status": EmailVerificationStatus.INVALID.value,
            "confidence": 0.0,
            "metadata": {},
        }

        # ── Syntax check ──────────────────────────────────────────────────────
        syntax_result = cls._check_syntax(raw_email)
        if not syntax_result["valid"]:
            result["metadata"]["syntax_error"] = syntax_result.get("error")
            return result

        result["syntax_valid"] = True
        result["normalized_value"] = syntax_result.get("normalized")
        result["status"] = EmailVerificationStatus.SYNTAX_VALID.value

        local_part = syntax_result.get("local_part", "")
        domain = syntax_result.get("domain", "")

        # ── Domain validation ─────────────────────────────────────────────────
        domain_valid = cls._validate_domain_format(domain)
        result["domain_valid"] = domain_valid

        if not domain_valid:
            result["confidence"] = compute_email_confidence(
                syntax_valid=True, domain_valid=False,
                mx_present=None, catch_all_risk=None,
                disposable_domain=None, role_account=None,
            )
            return result

        result["status"] = EmailVerificationStatus.DOMAIN_VALID.value

        # ── Risk heuristics ───────────────────────────────────────────────────
        disposable = domain.lower() in _DISPOSABLE_DOMAINS
        result["disposable_domain"] = disposable

        role = local_part.lower().split("+")[0] in _ROLE_PREFIXES
        result["role_account"] = role

        if disposable:
            result["metadata"]["disposable"] = True

        # ── MX check ──────────────────────────────────────────────────────────
        mx_result = cls._check_mx(domain)
        result["mx_present"] = mx_result.get("present")
        result["catch_all_risk"] = mx_result.get("catch_all_risk")
        if "error" in mx_result:
            result["metadata"]["mx_error"] = mx_result["error"]

        # ── Final status ──────────────────────────────────────────────────────
        mx_ok = result["mx_present"] is True or result["mx_present"] is None
        # None means DNS unavailable — be generous, don't penalize

        if disposable or (result["role_account"] and not result["mx_present"]):
            result["status"] = EmailVerificationStatus.RISKY.value
        elif result["mx_present"] is True:
            result["status"] = EmailVerificationStatus.VALID.value
        elif result["mx_present"] is False:
            result["status"] = EmailVerificationStatus.INVALID.value
        else:
            # DNS unavailable — keep as DOMAIN_VALID
            result["status"] = EmailVerificationStatus.DOMAIN_VALID.value

        result["confidence"] = compute_email_confidence(
            syntax_valid=True,
            domain_valid=domain_valid,
            mx_present=result["mx_present"],
            catch_all_risk=result["catch_all_risk"],
            disposable_domain=disposable,
            role_account=result["role_account"],
        )

        return result

    @staticmethod
    def _check_syntax(raw_email: str) -> dict[str, Any]:
        """
        Validate email syntax using email-validator if available,
        falling back to regex.
        """
        if _EMAIL_VALIDATOR_AVAILABLE:
            try:
                validated = validate_email(raw_email, check_deliverability=False)
                local = validated.local_part
                domain = validated.domain
                normalized = validated.normalized
                return {
                    "valid": True,
                    "local_part": local,
                    "domain": domain,
                    "normalized": normalized,
                }
            except EmailNotValidError as exc:
                return {"valid": False, "error": str(exc)}

        # Fallback regex
        pattern = re.compile(
            r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$"
        )
        raw_email = raw_email.strip()
        if not pattern.match(raw_email):
            return {"valid": False, "error": "syntax_regex_fail"}

        parts = raw_email.rsplit("@", 1)
        return {
            "valid": True,
            "local_part": parts[0],
            "domain": parts[1].lower(),
            "normalized": raw_email.lower(),
        }

    @staticmethod
    def _validate_domain_format(domain: str) -> bool:
        """Check that domain labels are well-formed (no requiring live DNS)."""
        if not domain or len(domain) > 255:
            return False
        labels = domain.rstrip(".").split(".")
        if len(labels) < 2:
            return False
        for label in labels:
            if not label or len(label) > 63:
                return False
            if not _DOMAIN_PART_RE.match(label):
                return False
        return True

    @staticmethod
    def _check_mx(domain: str) -> dict[str, Any]:
        """
        Check for MX records on the domain.

        Returns:
          {"present": True}           — MX found
          {"present": False}          — no MX records
          {"present": None, "error": "..."} — DNS unavailable or timeout
        """
        if not _DNS_AVAILABLE:
            return {"present": None, "error": "dns_library_unavailable"}

        try:
            answers = dns.resolver.resolve(domain, "MX", lifetime=5.0)
            has_mx = len(answers) > 0
            return {"present": has_mx}
        except dns.resolver.NXDOMAIN:
            return {"present": False}
        except dns.resolver.NoAnswer:
            # Domain exists but has no MX record — may use A record fallback
            return {"present": False}
        except dns.exception.Timeout:
            return {"present": None, "error": "dns_timeout"}
        except Exception as exc:
            return {"present": None, "error": f"dns_error:{type(exc).__name__}"}

    @staticmethod
    def _find_existing(
        db: Session,
        parsed_contact_id: str,
    ) -> EmailVerification | None:
        """Find a non-expired verification for this contact."""
        now = datetime.now(timezone.utc)
        return (
            db.query(EmailVerification)
            .filter(
                EmailVerification.parsed_contact_id == parsed_contact_id,
                (EmailVerification.expires_at.is_(None))
                | (EmailVerification.expires_at > now),
            )
            .order_by(EmailVerification.checked_at.desc())
            .first()
        )

    @staticmethod
    def _compute_expiry(
        status: str, checked_at: datetime
    ) -> datetime | None:
        if status == EmailVerificationStatus.VALID.value:
            return checked_at + timedelta(days=EMAIL_VALID_TTL_DAYS)
        if status == EmailVerificationStatus.DOMAIN_VALID.value:
            return checked_at + timedelta(days=EMAIL_DOMAIN_TTL_DAYS)
        if status == EmailVerificationStatus.RISKY.value:
            return checked_at + timedelta(days=EMAIL_RISKY_TTL_DAYS)
        # INVALID / SYNTAX_VALID / UNVERIFIED — set a long expiry so
        # they can be rechecked after the domain is fixed or re-imported
        return checked_at + timedelta(days=EMAIL_INVALID_TTL_DAYS)

    @staticmethod
    def _upsert(
        db: Session,
        target_email: str,
        parsed_contact_id: str | None,
        company_id: int | None,
        result: dict[str, Any],
        checked_at: datetime,
        expires_at: datetime | None,
    ) -> EmailVerification:
        """
        Create or update EmailVerification.
        If parsed_contact_id has an existing row, updates it in-place.
        """
        existing: EmailVerification | None = None
        if parsed_contact_id:
            existing = (
                db.query(EmailVerification)
                .filter(EmailVerification.parsed_contact_id == parsed_contact_id)
                .first()
            )

        meta_str = json.dumps(result["metadata"]) if result["metadata"] else None

        if existing:
            existing.target_value = target_email
            existing.normalized_value = result["normalized_value"]
            existing.status = result["status"]
            existing.confidence = result["confidence"]
            existing.syntax_valid = result["syntax_valid"]
            existing.domain_valid = result["domain_valid"]
            existing.mx_present = result["mx_present"]
            existing.catch_all_risk = result["catch_all_risk"]
            existing.disposable_domain = result["disposable_domain"]
            existing.role_account = result["role_account"]
            existing.verification_metadata_json = meta_str
            existing.checked_at = checked_at
            existing.expires_at = expires_at
            existing.updated_at = checked_at
            if company_id and not existing.company_id:
                existing.company_id = company_id
            return existing

        row = EmailVerification(
            target_value=target_email,
            normalized_value=result["normalized_value"],
            company_id=company_id,
            parsed_contact_id=parsed_contact_id,
            status=result["status"],
            confidence=result["confidence"],
            syntax_valid=result["syntax_valid"],
            domain_valid=result["domain_valid"],
            mx_present=result["mx_present"],
            catch_all_risk=result["catch_all_risk"],
            disposable_domain=result["disposable_domain"],
            role_account=result["role_account"],
            verification_metadata_json=meta_str,
            checked_at=checked_at,
            expires_at=expires_at,
        )
        db.add(row)
        db.flush()
        return row
