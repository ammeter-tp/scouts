"""
Phone Verification Service

Validates phone numbers through local checks using the `phonenumbers` library:
  1. Normalization (strip formatting)
  2. Parsing (country code extraction)
  3. Format validation (is_valid_number)
  4. Number type classification (mobile, fixed_line, VOIP, etc.)
  5. E.164 normalization for dedup / storage

`phonenumbers` is a Python port of Google's libphonenumber — the industry
standard for phone number validation. It does NOT do live carrier lookup.

Design:
- Idempotency: same (parsed_contact_id) → upsert
- Graceful degradation when phonenumbers not installed (falls back to regex)
- Non-transient failures → INVALID, no retry
- Returns PhoneVerification row (flushed, not committed — caller commits)

Recheck TTLs:
  VALID    → 90 days
  INVALID  → 180 days (number may be reassigned)
  RISKY    → 30 days

TODO Phase 2: carrier lookup via external provider
TODO Phase 2: line type confidence from historical data
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy.orm import Session

from app.discovery.verification.confidence import compute_phone_confidence
from app.discovery.verification.models import PhoneVerification, PhoneVerificationStatus

logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

PHONE_VALID_TTL_DAYS = 90
PHONE_INVALID_TTL_DAYS = 180
PHONE_RISKY_TTL_DAYS = 30

# ── phonenumbers availability ─────────────────────────────────────────────────

try:
    import phonenumbers
    from phonenumbers import (
        NumberParseException,
        PhoneNumberType,
        PhoneNumberFormat,
    )
    _PHONENUMBERS_AVAILABLE = True

    _NUMBER_TYPE_NAMES: dict[int, str] = {
        PhoneNumberType.MOBILE: "mobile",
        PhoneNumberType.FIXED_LINE: "fixed_line",
        PhoneNumberType.FIXED_LINE_OR_MOBILE: "fixed_line_or_mobile",
        PhoneNumberType.TOLL_FREE: "toll_free",
        PhoneNumberType.PREMIUM_RATE: "premium_rate",
        PhoneNumberType.SHARED_COST: "shared_cost",
        PhoneNumberType.VOIP: "voip",
        PhoneNumberType.PERSONAL_NUMBER: "personal_number",
        PhoneNumberType.PAGER: "pager",
        PhoneNumberType.UAN: "uan",
        PhoneNumberType.UNKNOWN: "unknown",
        PhoneNumberType.EMERGENCY: "emergency",
        PhoneNumberType.SHORT_CODE: "short_code",
        PhoneNumberType.STANDARD_RATE: "standard_rate",
    }
    _RISKY_TYPES: frozenset[int] = frozenset({
        PhoneNumberType.VOIP,
        PhoneNumberType.PAGER,
        PhoneNumberType.PREMIUM_RATE,
        PhoneNumberType.SHARED_COST,
        PhoneNumberType.UAN,
        PhoneNumberType.UNKNOWN,
    })

except ImportError:
    _PHONENUMBERS_AVAILABLE = False

# ── Fallback regex ────────────────────────────────────────────────────────────

_PHONE_REGEX = re.compile(r"^(\+)?[\d\s\-\(\)\.]{7,20}$")
_DIGITS_RE = re.compile(r"\D")


# ── PhoneVerificationService ──────────────────────────────────────────────────


class PhoneVerificationService:
    """
    Stateless phone verification service.
    """

    @classmethod
    def verify(
        cls,
        db: Session,
        target_phone: str,
        parsed_contact_id: str | None = None,
        company_id: int | None = None,
        default_region: str | None = None,
        force_recheck: bool = False,
    ) -> PhoneVerification:
        """
        Verify a phone number and persist/update the result.

        default_region: ISO 3166-1 alpha-2 country code (e.g. "US", "GB").
          Improves accuracy for numbers without leading "+".
        """
        if parsed_contact_id and not force_recheck:
            existing = cls._find_existing(db, parsed_contact_id)
            if existing:
                logger.debug(
                    "phone_verification_cached: contact=%s status=%s",
                    parsed_contact_id, existing.status,
                )
                return existing

        result = cls._run_checks(target_phone, default_region)
        now = datetime.now(timezone.utc)
        expires_at = cls._compute_expiry(result["status"], now)

        row = cls._upsert(
            db=db,
            target_phone=target_phone,
            parsed_contact_id=parsed_contact_id,
            company_id=company_id,
            result=result,
            checked_at=now,
            expires_at=expires_at,
        )

        log_level = logging.WARNING if result["status"] in (
            PhoneVerificationStatus.INVALID.value,
            PhoneVerificationStatus.RISKY.value,
        ) else logging.INFO

        logger.log(
            log_level,
            "phone_verified: contact=%s status=%s confidence=%.2f normalized=%s",
            parsed_contact_id or "(none)", result["status"],
            result["confidence"], result.get("normalized_value") or "(none)",
        )

        return row

    # ── Verification pipeline ─────────────────────────────────────────────────

    @classmethod
    def _run_checks(
        cls, raw_phone: str, default_region: str | None
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "normalized_value": None,
            "format_valid": False,
            "region_code": None,
            "country_code": None,
            "number_type": None,
            "status": PhoneVerificationStatus.INVALID.value,
            "confidence": 0.0,
            "metadata": {},
        }

        if not raw_phone or not raw_phone.strip():
            return result

        if _PHONENUMBERS_AVAILABLE:
            return cls._run_phonenumbers(raw_phone, default_region, result)
        return cls._run_fallback(raw_phone, result)

    @staticmethod
    def _run_phonenumbers(
        raw_phone: str, default_region: str | None, result: dict[str, Any]
    ) -> dict[str, Any]:
        try:
            parsed = phonenumbers.parse(raw_phone, default_region)
        except NumberParseException as exc:
            result["metadata"]["parse_error"] = str(exc)
            return result

        # Basic format check
        is_possible = phonenumbers.is_possible_number(parsed)
        result["format_valid"] = is_possible

        if not is_possible:
            result["metadata"]["reason"] = "not_possible"
            return result

        result["status"] = PhoneVerificationStatus.FORMAT_VALID.value

        # Region / country code
        region = phonenumbers.region_code_for_number(parsed)
        result["region_code"] = region
        result["country_code"] = str(parsed.country_code) if parsed.country_code else None
        has_country = bool(parsed.country_code)

        if region:
            result["status"] = PhoneVerificationStatus.REGION_CONSISTENT.value

        # Full validity
        is_valid = phonenumbers.is_valid_number(parsed)
        phonenumbers_valid = is_valid

        # Number type
        num_type_code = phonenumbers.number_type(parsed)
        type_name = _NUMBER_TYPE_NAMES.get(num_type_code, "unknown")
        result["number_type"] = type_name

        # E.164 normalization
        try:
            result["normalized_value"] = phonenumbers.format_number(
                parsed, PhoneNumberFormat.E164
            )
        except Exception:
            pass

        # Final status
        if is_valid:
            if num_type_code in _RISKY_TYPES:
                result["status"] = PhoneVerificationStatus.RISKY.value
            else:
                result["status"] = PhoneVerificationStatus.VALID.value
        else:
            result["status"] = PhoneVerificationStatus.INVALID.value

        result["confidence"] = compute_phone_confidence(
            format_valid=is_possible,
            phonenumbers_valid=phonenumbers_valid,
            has_country_code=has_country,
            number_type=type_name,
        )
        return result

    @staticmethod
    def _run_fallback(raw_phone: str, result: dict[str, Any]) -> dict[str, Any]:
        """Regex-only fallback when phonenumbers is not installed."""
        raw = raw_phone.strip()
        if not _PHONE_REGEX.match(raw):
            result["metadata"]["reason"] = "regex_fail"
            return result

        digits = re.sub(r"\D", "", raw)
        if len(digits) < 7 or len(digits) > 15:
            result["metadata"]["reason"] = "length_invalid"
            return result

        result["format_valid"] = True
        result["normalized_value"] = ("+" + digits) if raw.startswith("+") else digits
        result["status"] = PhoneVerificationStatus.FORMAT_VALID.value
        result["confidence"] = compute_phone_confidence(
            format_valid=True,
            phonenumbers_valid=None,
            has_country_code=raw.startswith("+"),
            number_type=None,
        )
        result["metadata"]["method"] = "regex_fallback"
        return result

    @staticmethod
    def _find_existing(
        db: Session, parsed_contact_id: str
    ) -> PhoneVerification | None:
        now = datetime.now(timezone.utc)
        return (
            db.query(PhoneVerification)
            .filter(
                PhoneVerification.parsed_contact_id == parsed_contact_id,
                (PhoneVerification.expires_at.is_(None))
                | (PhoneVerification.expires_at > now),
            )
            .order_by(PhoneVerification.checked_at.desc())
            .first()
        )

    @staticmethod
    def _compute_expiry(status: str, checked_at: datetime) -> datetime | None:
        if status == PhoneVerificationStatus.VALID.value:
            return checked_at + timedelta(days=PHONE_VALID_TTL_DAYS)
        if status in (
            PhoneVerificationStatus.FORMAT_VALID.value,
            PhoneVerificationStatus.REGION_CONSISTENT.value,
            PhoneVerificationStatus.RISKY.value,
        ):
            return checked_at + timedelta(days=PHONE_RISKY_TTL_DAYS)
        return checked_at + timedelta(days=PHONE_INVALID_TTL_DAYS)

    @staticmethod
    def _upsert(
        db: Session,
        target_phone: str,
        parsed_contact_id: str | None,
        company_id: int | None,
        result: dict[str, Any],
        checked_at: datetime,
        expires_at: datetime | None,
    ) -> PhoneVerification:
        existing: PhoneVerification | None = None
        if parsed_contact_id:
            existing = (
                db.query(PhoneVerification)
                .filter(PhoneVerification.parsed_contact_id == parsed_contact_id)
                .first()
            )

        meta_str = json.dumps(result["metadata"]) if result["metadata"] else None

        if existing:
            existing.target_value = target_phone
            existing.normalized_value = result["normalized_value"]
            existing.status = result["status"]
            existing.confidence = result["confidence"]
            existing.format_valid = result["format_valid"]
            existing.region_code = result["region_code"]
            existing.country_code = result["country_code"]
            existing.number_type = result["number_type"]
            existing.validation_metadata_json = meta_str
            existing.checked_at = checked_at
            existing.expires_at = expires_at
            existing.updated_at = checked_at
            if company_id and not existing.company_id:
                existing.company_id = company_id
            return existing

        row = PhoneVerification(
            target_value=target_phone,
            normalized_value=result["normalized_value"],
            company_id=company_id,
            parsed_contact_id=parsed_contact_id,
            status=result["status"],
            confidence=result["confidence"],
            format_valid=result["format_valid"],
            region_code=result["region_code"],
            country_code=result["country_code"],
            number_type=result["number_type"],
            validation_metadata_json=meta_str,
            checked_at=checked_at,
            expires_at=expires_at,
        )
        db.add(row)
        db.flush()
        return row
