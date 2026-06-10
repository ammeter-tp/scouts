"""
Normalization Service

Transforms raw parsed values into canonical forms for matching and storage.

Rules:
- Raw values are NEVER mutated — normalized output goes to norm_* fields
- All methods return None if input is None or too short to normalize
- Methods are stateless pure functions — safe to use anywhere

Coverage:
  domain      → lowercase, strip scheme/www/trailing path
  website     → normalize scheme + domain, strip tracking params
  name        → lowercase, strip legal suffixes, trim whitespace
  phone       → strip non-digit characters, E.164-like normalization
  social_url  → canonicalize LinkedIn company/profile URLs; others as-is

Phase 2 extensions (marked with TODO):
- Phone: full libphonenumber integration
- Name: stemming, transliteration, abbreviation expansion
- Domain: punycode normalization
- Social: Twitter handle normalization, GitHub org normalization
"""
from __future__ import annotations

import logging
import re
import unicodedata
from urllib.parse import urlparse, urlunparse

from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


# ── Regex patterns ────────────────────────────────────────────────────────────

_SCHEME_RE = re.compile(r"^https?://", re.IGNORECASE)
_TRAILING_SLASH_RE = re.compile(r"/+$")
_MULTI_SPACE_RE = re.compile(r"\s+")
_NON_DIGIT_RE = re.compile(r"[^\d+]")
_LEGAL_SUFFIXES_RE = re.compile(
    r"\s+(inc\.?|llc\.?|ltd\.?|corp\.?|co\.?|limited|incorporated|gmbh|s\.a\.?|b\.v\.?|pty\.?|pvt\.?)$",
    re.IGNORECASE,
)

# Tracking/analytics query parameters to strip from URLs
_TRACKING_PARAMS = frozenset({
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "fbclid", "gclid", "ref", "source",
})

# LinkedIn canonical URL prefixes
_LINKEDIN_COMPANY_PREFIX = "https://www.linkedin.com/company/"
_LINKEDIN_IN_PREFIX = "https://www.linkedin.com/in/"
_LINKEDIN_RE = re.compile(
    r"(?:https?://)?(?:www\.)?linkedin\.com/(?:company|in)/([^/?\s]+)",
    re.IGNORECASE,
)


# ── NormalizationService ──────────────────────────────────────────────────────


class NormalizationService:
    """
    Stateless normalization functions.
    All methods are classmethods — no instance state.
    """

    @classmethod
    def normalize_domain(cls, raw_domain: str | None) -> str | None:
        """
        Normalize a domain string for matching.

        Transformations:
          - Strip http(s):// scheme
          - Lowercase
          - Strip www. prefix
          - Strip trailing slash and any path/query/fragment
          - Trim whitespace

        Examples:
          "https://www.Example.com/about" → "example.com"
          "HTTP://Sub.Domain.io/"         → "sub.domain.io"
          "example.com"                   → "example.com"
        """
        if not raw_domain or not raw_domain.strip():
            return None

        d = raw_domain.strip()

        # Remove scheme
        d = _SCHEME_RE.sub("", d)

        # Take only the host part (strip path, query, fragment)
        if "/" in d:
            d = d.split("/")[0]
        if "?" in d:
            d = d.split("?")[0]
        if "#" in d:
            d = d.split("#")[0]

        # Remove port number
        if ":" in d:
            d = d.split(":")[0]

        # Lowercase
        d = d.lower().strip()

        # Remove www. prefix
        if d.startswith("www."):
            d = d[4:]

        # Sanity: must contain at least one dot
        if not d or "." not in d:
            return None

        return d

    @classmethod
    def normalize_website(cls, raw_url: str | None) -> str | None:
        """
        Normalize a website URL.

        Transformations:
          - Add https:// scheme if missing
          - Lowercase scheme + host
          - Strip tracking query parameters
          - Strip trailing slash from path
          - Preserve path (beyond root), but strip known noise

        Returns a canonical URL string.
        """
        if not raw_url or not raw_url.strip():
            return None

        url = raw_url.strip()

        # Add scheme if missing
        if not _SCHEME_RE.match(url):
            url = "https://" + url

        try:
            parsed = urlparse(url)
        except Exception:
            return None

        host = (parsed.hostname or "").lower()
        if not host or "." not in host:
            return None

        # Strip tracking query params
        if parsed.query:
            from urllib.parse import parse_qs, urlencode
            try:
                params = parse_qs(parsed.query, keep_blank_values=True)
                clean = {k: v for k, v in params.items() if k.lower() not in _TRACKING_PARAMS}
                clean_query = urlencode(clean, doseq=True)
            except Exception:
                clean_query = ""
        else:
            clean_query = ""

        # Normalize path: strip trailing slashes but keep non-root paths
        path = _TRAILING_SLASH_RE.sub("", parsed.path) or "/"

        normalized = urlunparse((
            "https",
            host,
            path if path != "/" else "",
            "",          # params
            clean_query,
            "",          # fragment — always strip
        ))

        return normalized

    @classmethod
    def normalize_company_name(cls, raw_name: str | None) -> str | None:
        """
        Normalize a company name for matching.

        Transformations:
          - Strip leading/trailing whitespace
          - Collapse internal whitespace
          - Strip common legal suffixes (Inc, LLC, Ltd, etc.)
          - Lowercase for comparison
          - Unicode NFKD normalization (handle fancy chars)

        The normalized form is for MATCHING ONLY — display name uses raw_name.

        Examples:
          "Acme Corp." → "acme"
          "WIDGETS LLC" → "widgets"
          "Example Inc" → "example"
        """
        if not raw_name or not raw_name.strip():
            return None

        name = raw_name.strip()

        # Unicode normalization (decompose + remove combining chars)
        name = unicodedata.normalize("NFKD", name)
        name = "".join(c for c in name if not unicodedata.combining(c))

        # Collapse whitespace
        name = _MULTI_SPACE_RE.sub(" ", name).strip()

        # Strip legal suffixes (iteratively — "Foo Corp. Inc." → "Foo")
        for _ in range(3):
            new_name = _LEGAL_SUFFIXES_RE.sub("", name).strip().rstrip(",").strip()
            if new_name == name:
                break
            name = new_name

        # Lowercase for comparison
        name = name.lower()

        if not name:
            return None

        return name

    @classmethod
    def normalize_phone(cls, raw_phone: str | None) -> str | None:
        """
        Basic phone normalization.

        Strips all non-digit characters except leading +.
        Does NOT do full E.164 formatting (requires libphonenumber — Phase 2 TODO).

        Examples:
          "(800) 555-1234"  → "+18005551234" (if US context)
          "+44 20 7946 0958" → "+442079460958"
          "555-1234"        → "5551234"

        TODO Phase 2: integrate libphonenumber for full E.164
        """
        if not raw_phone or not raw_phone.strip():
            return None

        phone = raw_phone.strip()

        # Preserve leading +
        has_plus = phone.startswith("+")
        digits = re.sub(r"\D", "", phone)

        if not digits:
            return None

        if len(digits) < 7 or len(digits) > 15:
            return None  # clearly invalid

        return ("+" + digits) if has_plus else digits

    @classmethod
    def normalize_social_url(cls, platform: str, raw_url: str | None) -> str | None:
        """
        Canonicalize a social media profile URL.

        Currently handles:
          - linkedin (company and person profiles)
          - others: return lowercased URL with scheme

        TODO Phase 2: Twitter handle normalization, GitHub org, Crunchbase
        """
        if not raw_url or not raw_url.strip():
            return None

        url = raw_url.strip()
        platform_lower = platform.lower()

        if platform_lower == "linkedin":
            match = _LINKEDIN_RE.search(url)
            if match:
                slug = match.group(1).rstrip("/").lower()
                if "/company/" in url.lower() or "/in/" not in url.lower():
                    return f"{_LINKEDIN_COMPANY_PREFIX}{slug}/"
                else:
                    return f"{_LINKEDIN_IN_PREFIX}{slug}/"
            # Can't normalize — return as-is lowercased
            return url.lower()

        # Generic: ensure scheme, lowercase
        if not _SCHEME_RE.match(url):
            url = "https://" + url
        return url.lower()

    @classmethod
    def normalize_parsed_company(
        cls,
        db_or_none,   # Session or None — accepted but not used (kept for API symmetry)
        parsed,       # ParsedCompany
    ) -> None:
        """
        Apply normalization to all norm_* fields of a ParsedCompany in-place.

        Updates: norm_name, norm_domain, norm_website, norm_phone
        Also normalizes ParsedContact.normalized_value and
        ParsedSocial.normalized_url on the related objects.

        Does NOT flush/commit — caller is responsible.
        """
        # Name
        parsed.norm_name = NormalizationService.normalize_company_name(parsed.raw_name)

        # Domain: prefer raw_domain, fall back to website
        raw_domain = parsed.raw_domain or parsed.raw_website
        parsed.norm_domain = NormalizationService.normalize_domain(raw_domain)

        # If we got norm_domain from website but raw_website exists, also normalize website
        parsed.norm_website = NormalizationService.normalize_website(parsed.raw_website)

        # Phone
        parsed.norm_phone = NormalizationService.normalize_phone(parsed.raw_phone)

        # Normalize loaded contacts
        for contact in parsed.contacts:
            if contact.contact_type == "phone":
                contact.normalized_value = NormalizationService.normalize_phone(
                    contact.raw_value
                )
            elif contact.contact_type == "email":
                contact.normalized_value = (contact.raw_value or "").lower().strip() or None

        # Normalize loaded socials
        for social in parsed.socials:
            social.normalized_url = NormalizationService.normalize_social_url(
                social.platform, social.raw_url
            )
