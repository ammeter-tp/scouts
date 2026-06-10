"""
Social Link Verification Service

Validates social media URLs through local structural checks:
  1. URL normalization (scheme, lowercase host)
  2. Platform detection from URL host/path
  3. Profile/page slug extraction
  4. Platform-specific pattern validation
  5. Optional lightweight HTTP HEAD check (off by default — too expensive/rate-limited)

Supported platforms:
  linkedin, twitter/x, facebook, instagram, github,
  youtube, crunchbase, angellist, generic (fallback)

Design:
- Stateless service — pass Session per call
- Idempotency: same (parsed_social_id) → upsert
- HTTP reachability check is opt-in via `check_reachability=True`
  (respects timeout; never blocks pipeline if platform rate-limits)
- Returns SocialVerification row (flushed, not committed)

Recheck TTLs:
  VALID            → 14 days (social profiles change)
  PLATFORM_MATCH   → 7 days
  INVALID/BROKEN   → 30 days

TODO Phase 2: live profile scraping with anti-ban foundation
TODO Phase 2: profile entity matching (does slug match company name?)
TODO Phase 2: follower count / activity signals for trust scoring
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

from sqlalchemy.orm import Session

from app.discovery.verification.confidence import compute_social_confidence
from app.discovery.verification.models import SocialVerification, SocialVerificationStatus

logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

SOCIAL_VALID_TTL_DAYS = 14
SOCIAL_PLATFORM_TTL_DAYS = 7
SOCIAL_INVALID_TTL_DAYS = 30

# Timeout for optional HTTP check
_HTTP_TIMEOUT_SECONDS = 5.0

# ── Platform registry ─────────────────────────────────────────────────────────
# Each entry: (host_pattern, path_pattern, slug_group)
# host_pattern: regex matching the URL host
# path_pattern: regex matching the URL path; group 1 captures the profile slug

_PLATFORM_PATTERNS: dict[str, dict] = {
    "linkedin": {
        "hosts": re.compile(r"(?:www\.)?linkedin\.com$", re.IGNORECASE),
        "path": re.compile(r"^/(?:company|in|school|showcase)/([^/?\s]+)", re.IGNORECASE),
        "min_slug_length": 2,
    },
    "twitter": {
        "hosts": re.compile(r"(?:www\.)?(?:twitter\.com|x\.com)$", re.IGNORECASE),
        "path": re.compile(r"^/([A-Za-z0-9_]{1,50})(?:/.*)?$"),
        "min_slug_length": 1,
        "exclude_slugs": frozenset({"home", "explore", "notifications", "messages",
                                    "i", "hashtag", "intent", "share", "compose"}),
    },
    "facebook": {
        "hosts": re.compile(r"(?:www\.)?(?:facebook\.com|fb\.com)$", re.IGNORECASE),
        "path": re.compile(r"^/([^/?\s]+)", re.IGNORECASE),
        "min_slug_length": 3,
        "exclude_slugs": frozenset({"home", "events", "groups", "marketplace",
                                    "watch", "gaming", "pages", "ads", "login",
                                    "sharer", "share", "dialog"}),
    },
    "instagram": {
        "hosts": re.compile(r"(?:www\.)?instagram\.com$", re.IGNORECASE),
        "path": re.compile(r"^/([A-Za-z0-9_.]+)(?:/.*)?$"),
        "min_slug_length": 1,
        "exclude_slugs": frozenset({"p", "explore", "accounts", "direct",
                                    "stories", "reels", "tv"}),
    },
    "github": {
        "hosts": re.compile(r"(?:www\.)?github\.com$", re.IGNORECASE),
        "path": re.compile(r"^/([A-Za-z0-9\-]+)(?:/.*)?$"),
        "min_slug_length": 1,
        "exclude_slugs": frozenset({"features", "pricing", "about", "contact",
                                    "explore", "marketplace", "topics", "trending",
                                    "collections", "login", "signup", "orgs",
                                    "join", "organizations"}),
    },
    "youtube": {
        "hosts": re.compile(r"(?:www\.)?youtube\.com$", re.IGNORECASE),
        "path": re.compile(r"^/(?:channel/|c/|user/|@)([^/?\s]+)", re.IGNORECASE),
        "min_slug_length": 2,
    },
    "crunchbase": {
        "hosts": re.compile(r"(?:www\.)?crunchbase\.com$", re.IGNORECASE),
        "path": re.compile(r"^/(?:organization|person)/([^/?\s]+)", re.IGNORECASE),
        "min_slug_length": 2,
    },
    "angellist": {
        "hosts": re.compile(r"(?:www\.)?(?:angel\.co|wellfound\.com)$", re.IGNORECASE),
        "path": re.compile(r"^/(?:company/)?([^/?\s]+)", re.IGNORECASE),
        "min_slug_length": 2,
    },
}

# Normalized platform names from URL that map to our known platforms
_HOST_TO_PLATFORM: dict[str, str] = {
    "linkedin.com": "linkedin",
    "twitter.com": "twitter",
    "x.com": "twitter",
    "facebook.com": "facebook",
    "fb.com": "facebook",
    "instagram.com": "instagram",
    "github.com": "github",
    "youtube.com": "youtube",
    "crunchbase.com": "crunchbase",
    "angel.co": "angellist",
    "wellfound.com": "angellist",
}


# ── SocialVerificationService ─────────────────────────────────────────────────


class SocialVerificationService:
    """
    Stateless social URL verification service.
    """

    @classmethod
    def verify(
        cls,
        db: Session,
        platform: str,
        target_url: str,
        parsed_social_id: str | None = None,
        company_id: int | None = None,
        check_reachability: bool = False,
        force_recheck: bool = False,
    ) -> SocialVerification:
        """
        Verify a social media URL and persist the result.

        check_reachability: if True, performs a lightweight HTTP HEAD check.
          Off by default — too expensive/rate-limited for mass verification.
        """
        if parsed_social_id and not force_recheck:
            existing = cls._find_existing(db, parsed_social_id)
            if existing:
                logger.debug(
                    "social_verification_cached: social=%s status=%s",
                    parsed_social_id, existing.status,
                )
                return existing

        result = cls._run_checks(platform, target_url, check_reachability)
        now = datetime.now(timezone.utc)
        expires_at = cls._compute_expiry(result["status"], now)

        row = cls._upsert(
            db=db,
            platform=platform,
            target_url=target_url,
            parsed_social_id=parsed_social_id,
            company_id=company_id,
            result=result,
            checked_at=now,
            expires_at=expires_at,
        )

        log_level = logging.WARNING if result["status"] in (
            SocialVerificationStatus.INVALID.value,
            SocialVerificationStatus.BROKEN.value,
            SocialVerificationStatus.RISKY.value,
        ) else logging.INFO

        logger.log(
            log_level,
            "social_verified: social=%s platform=%s status=%s confidence=%.2f",
            parsed_social_id or "(none)", platform,
            result["status"], result["confidence"],
        )

        return row

    @classmethod
    def detect_platform(cls, url: str) -> str:
        """
        Detect the platform from a URL.
        Returns canonical platform name or 'unknown'.
        """
        try:
            parsed = urlparse(url if "://" in url else "https://" + url)
            host = (parsed.hostname or "").lower().removeprefix("www.")
            return _HOST_TO_PLATFORM.get(host, "unknown")
        except Exception:
            return "unknown"

    # ── Verification pipeline ─────────────────────────────────────────────────

    @classmethod
    def _run_checks(
        cls,
        platform: str,
        raw_url: str,
        check_reachability: bool,
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "normalized_url": None,
            "platform_match": False,
            "company_match_hint": None,
            "reachable": None,
            "status": SocialVerificationStatus.INVALID.value,
            "confidence": 0.0,
            "metadata": {},
        }

        if not raw_url or not raw_url.strip():
            return result

        # ── 1. URL normalization + structure check ────────────────────────────
        norm_url = cls._normalize_url(raw_url)
        if not norm_url:
            result["metadata"]["reason"] = "normalization_failed"
            return result

        result["normalized_url"] = norm_url
        result["status"] = SocialVerificationStatus.URL_VALID.value

        # ── 2. Platform pattern matching ──────────────────────────────────────
        slug, platform_matched = cls._match_platform(platform, norm_url)
        result["platform_match"] = platform_matched
        result["company_match_hint"] = slug

        if not platform_matched:
            result["metadata"]["reason"] = "platform_pattern_mismatch"
            # Check if URL belongs to a totally different platform
            detected = cls.detect_platform(norm_url)
            if detected != "unknown" and detected != platform.lower():
                result["status"] = SocialVerificationStatus.RISKY.value
                result["metadata"]["detected_platform"] = detected
        else:
            result["status"] = (
                SocialVerificationStatus.VALID.value
                if slug
                else SocialVerificationStatus.PLATFORM_MATCH.value
            )

        # ── 3. Optional HTTP reachability check ───────────────────────────────
        if check_reachability and platform_matched:
            reachable = cls._check_reachability(norm_url)
            result["reachable"] = reachable
            if reachable is False:
                result["status"] = SocialVerificationStatus.BROKEN.value
                result["metadata"]["reachable"] = False

        result["confidence"] = compute_social_confidence(
            url_valid=True,
            platform_match=result["platform_match"],
            slug_extracted=bool(slug),
            reachable=result["reachable"],
        )

        return result

    @staticmethod
    def _normalize_url(raw_url: str) -> str | None:
        """Produce a clean canonical URL for a social link."""
        url = raw_url.strip()
        if not url:
            return None

        if not re.match(r"^https?://", url, re.IGNORECASE):
            url = "https://" + url

        try:
            parsed = urlparse(url)
            if not parsed.hostname or "." not in parsed.hostname:
                return None
            host = parsed.hostname.lower()
            path = parsed.path.rstrip("/")
            query = parsed.query  # preserve query for platforms that need it
            return f"https://{host}{path}" + (f"?{query}" if query else "")
        except Exception:
            return None

    @staticmethod
    def _match_platform(platform: str, norm_url: str) -> tuple[str | None, bool]:
        """
        Check if the URL matches the expected platform pattern.
        Returns (slug_or_None, platform_matched).
        """
        platform_key = platform.lower()
        # Map aliases
        if platform_key in ("x", "x.com"):
            platform_key = "twitter"

        pattern_def = _PLATFORM_PATTERNS.get(platform_key)
        if not pattern_def:
            # Unknown platform — accept any valid URL as match
            return None, True

        try:
            parsed = urlparse(norm_url)
            host = (parsed.hostname or "").lower()

            # Check host matches platform
            if not pattern_def["hosts"].search(host):
                return None, False

            # Check path pattern and extract slug
            path_match = pattern_def["path"].search(parsed.path)
            if not path_match:
                return None, True  # host matches but no profile slug — partial match

            slug = path_match.group(1).rstrip("/").lower()

            # Validate slug length
            min_len = pattern_def.get("min_slug_length", 1)
            if len(slug) < min_len:
                return None, True

            # Exclude known non-profile paths
            excluded = pattern_def.get("exclude_slugs", frozenset())
            if slug in excluded:
                return None, True

            return slug, True

        except Exception:
            return None, False

    @staticmethod
    def _check_reachability(url: str) -> bool | None:
        """
        Cheap HTTP HEAD check. Returns True/False/None (None = error/timeout).
        """
        try:
            import httpx
            with httpx.Client(timeout=_HTTP_TIMEOUT_SECONDS, follow_redirects=True) as client:
                response = client.head(url)
                return 200 <= response.status_code < 400
        except Exception:
            return None

    @staticmethod
    def _find_existing(
        db: Session, parsed_social_id: str
    ) -> SocialVerification | None:
        now = datetime.now(timezone.utc)
        return (
            db.query(SocialVerification)
            .filter(
                SocialVerification.parsed_social_id == parsed_social_id,
                (SocialVerification.expires_at.is_(None))
                | (SocialVerification.expires_at > now),
            )
            .order_by(SocialVerification.checked_at.desc())
            .first()
        )

    @staticmethod
    def _compute_expiry(status: str, checked_at: datetime) -> datetime | None:
        if status == SocialVerificationStatus.VALID.value:
            return checked_at + timedelta(days=SOCIAL_VALID_TTL_DAYS)
        if status == SocialVerificationStatus.PLATFORM_MATCH.value:
            return checked_at + timedelta(days=SOCIAL_PLATFORM_TTL_DAYS)
        return checked_at + timedelta(days=SOCIAL_INVALID_TTL_DAYS)

    @staticmethod
    def _upsert(
        db: Session,
        platform: str,
        target_url: str,
        parsed_social_id: str | None,
        company_id: int | None,
        result: dict[str, Any],
        checked_at: datetime,
        expires_at: datetime | None,
    ) -> SocialVerification:
        existing: SocialVerification | None = None
        if parsed_social_id:
            existing = (
                db.query(SocialVerification)
                .filter(SocialVerification.parsed_social_id == parsed_social_id)
                .first()
            )

        meta_str = json.dumps(result["metadata"]) if result["metadata"] else None

        if existing:
            existing.target_url = target_url
            existing.normalized_url = result["normalized_url"]
            existing.status = result["status"]
            existing.confidence = result["confidence"]
            existing.platform_match = result["platform_match"]
            existing.company_match_hint = result["company_match_hint"]
            existing.reachable = result["reachable"]
            existing.verification_metadata_json = meta_str
            existing.checked_at = checked_at
            existing.expires_at = expires_at
            existing.updated_at = checked_at
            if company_id and not existing.company_id:
                existing.company_id = company_id
            return existing

        row = SocialVerification(
            platform=platform,
            target_url=target_url,
            normalized_url=result["normalized_url"],
            company_id=company_id,
            parsed_social_id=parsed_social_id,
            status=result["status"],
            confidence=result["confidence"],
            platform_match=result["platform_match"],
            company_match_hint=result["company_match_hint"],
            reachable=result["reachable"],
            verification_metadata_json=meta_str,
            checked_at=checked_at,
            expires_at=expires_at,
        )
        db.add(row)
        db.flush()
        return row
