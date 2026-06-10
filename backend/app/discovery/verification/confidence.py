"""
Verification Confidence Model

Deterministic confidence calculation for email, phone, and social verification.

Rules are designed to be:
- Explainable: each signal has a fixed weight
- Additive: start from base, adjust per signal
- Bounded: always clamps to [0.0, 1.0]

Confidence interpretation:
  0.0 – 0.2  : clearly invalid or unverified
  0.2 – 0.4  : structural validation only (syntax / format)
  0.4 – 0.6  : domain-level or region-level validation
  0.6 – 0.8  : strong structural validity, likely deliverable
  0.8 – 1.0  : high trust — MX present, valid phonenumber, reachable social

These weights are a starting point. Phase 2 can tune per-source or
per-integration-provider calibration.

TODO Phase 2: calibrate weights from historical delivery/bounce data
TODO Phase 2: factor in source confidence (parsed.confidence) as prior
"""
from __future__ import annotations


# ── Email Confidence ──────────────────────────────────────────────────────────

# Base scores — each check builds on the previous
_EMAIL_SYNTAX_BASE = 0.35
_EMAIL_DOMAIN_BONUS = 0.15      # domain resolves / is well-formed
_EMAIL_MX_BONUS = 0.30          # MX record present
# Risk deductions
_EMAIL_DISPOSABLE_PENALTY = 0.30
_EMAIL_CATCHALL_PENALTY = 0.15
_EMAIL_ROLE_PENALTY = 0.10


def compute_email_confidence(
    syntax_valid: bool | None,
    domain_valid: bool | None,
    mx_present: bool | None,
    catch_all_risk: bool | None,
    disposable_domain: bool | None,
    role_account: bool | None,
) -> float:
    """
    Compute confidence [0.0, 1.0] for an email verification result.

    Designed to produce intuitive values:
      invalid syntax       → 0.0
      syntax only          → ~0.35
      syntax + domain      → ~0.50
      syntax + domain + MX → ~0.80
      minus disposable     → ~0.50
      minus catch-all      → ~0.65
    """
    if not syntax_valid:
        return 0.0

    score = _EMAIL_SYNTAX_BASE

    if domain_valid:
        score += _EMAIL_DOMAIN_BONUS

    if mx_present:
        score += _EMAIL_MX_BONUS

    # Risk deductions (only if the check actually ran — None means unknown)
    if disposable_domain is True:
        score -= _EMAIL_DISPOSABLE_PENALTY

    if catch_all_risk is True:
        score -= _EMAIL_CATCHALL_PENALTY

    if role_account is True:
        score -= _EMAIL_ROLE_PENALTY

    return max(0.0, min(1.0, score))


# ── Phone Confidence ──────────────────────────────────────────────────────────

_PHONE_FORMAT_BASE = 0.35
_PHONE_VALID_BONUS = 0.40       # phonenumbers considers it valid
_PHONE_COUNTRY_BONUS = 0.10     # has parseable country code
# Type adjustments
_PHONE_MOBILE_BONUS = 0.05
_PHONE_VOIP_PENALTY = 0.20
_PHONE_UNKNOWN_TYPE_PENALTY = 0.05


def compute_phone_confidence(
    format_valid: bool | None,
    phonenumbers_valid: bool | None,
    has_country_code: bool | None,
    number_type: str | None,
) -> float:
    """
    Compute confidence [0.0, 1.0] for a phone verification result.

    Designed to produce:
      invalid format        → 0.0
      format valid only     → ~0.35
      phonenumbers valid    → ~0.75
      with country code     → ~0.85
      minus VOIP type       → ~0.65
    """
    if not format_valid:
        return 0.0

    score = _PHONE_FORMAT_BASE

    if phonenumbers_valid:
        score += _PHONE_VALID_BONUS

    if has_country_code:
        score += _PHONE_COUNTRY_BONUS

    # Number type adjustments
    if number_type:
        nt = number_type.lower()
        if nt in ("mobile", "fixed_line_or_mobile"):
            score += _PHONE_MOBILE_BONUS
        elif nt in ("voip", "pager", "uan", "shared_cost", "unknown"):
            score -= _PHONE_VOIP_PENALTY

    return max(0.0, min(1.0, score))


# ── Social Confidence ─────────────────────────────────────────────────────────

_SOCIAL_URL_BASE = 0.25
_SOCIAL_PLATFORM_BONUS = 0.30   # URL matches known platform pattern
_SOCIAL_SLUG_BONUS = 0.20       # non-trivial profile slug extracted
_SOCIAL_REACHABLE_BONUS = 0.25  # HTTP check returned 2xx (if performed)


def compute_social_confidence(
    url_valid: bool | None,
    platform_match: bool | None,
    slug_extracted: bool | None,
    reachable: bool | None,
) -> float:
    """
    Compute confidence [0.0, 1.0] for a social verification result.

    Designed to produce:
      invalid URL              → 0.0
      valid URL                → ~0.25
      valid URL + platform     → ~0.55
      + slug extracted         → ~0.75
      + reachable (HTTP check) → ~1.00 (clamped to 1.0)
    """
    if not url_valid:
        return 0.0

    score = _SOCIAL_URL_BASE

    if platform_match:
        score += _SOCIAL_PLATFORM_BONUS

    if slug_extracted:
        score += _SOCIAL_SLUG_BONUS

    if reachable is True:
        score += _SOCIAL_REACHABLE_BONUS

    return max(0.0, min(1.0, score))


# ── Verification Score (company-level) ────────────────────────────────────────


def compute_verification_score(
    best_email_confidence: float | None,
    best_phone_confidence: float | None,
    best_social_confidence: float | None,
) -> float:
    """
    Compute an overall verification score [0.0, 1.0] for a company.

    Weights:
      email  50%
      phone  30%
      social 20%

    Missing signals default to 0.0.

    TODO Phase 2: weight by source importance, company type (B2B vs B2C),
    and industry (phone more important for some verticals).
    """
    email_score = (best_email_confidence or 0.0) * 0.50
    phone_score = (best_phone_confidence or 0.0) * 0.30
    social_score = (best_social_confidence or 0.0) * 0.20

    return round(min(1.0, email_score + phone_score + social_score), 4)
