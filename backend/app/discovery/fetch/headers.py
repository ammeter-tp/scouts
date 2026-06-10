"""
Header Profile Management and User-Agent Pool

Provides realistic, rotatable HTTP header sets for fetch requests.
Profiles simulate common browsers to reduce fingerprint-based detection.

Profile selection:
  - Explicit: fetch_request.headers_profile = "desktop_chrome"
  - Policy-driven: policy.headers_profile = "desktop_firefox"
  - Random: HeaderProfileResolver.resolve(None) picks from _DEFAULT_ROTATION_POOL

Extension points for Phase 2:
  - Per-source profile pinning in policy config
  - Per-domain profile overrides
  - Cookie jar injection per session
  - TLS fingerprint randomisation (requires browser or custom httpx transport)

TODO Phase 2: add profile fingerprint stats tracking (which profiles get blocked)
TODO Phase 2: source-health-aware profile cycling (avoid profiles that get flagged)
"""
from __future__ import annotations

import logging
import random
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)


# ── Desktop Chrome user-agents (stable, common) ───────────────────────────────

_CHROME_UAS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_3) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
]

_FIREFOX_UAS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14.3; rv:123.0) Gecko/20100101 Firefox/123.0",
    "Mozilla/5.0 (X11; Linux x86_64; rv:122.0) Gecko/20100101 Firefox/122.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
]

_MOBILE_CHROME_UAS = [
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.6261.105 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13; SM-G991B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) CriOS/122.0.6261.89 Mobile/15E148 Safari/604.1",
]


# ── HeaderProfile dataclass ───────────────────────────────────────────────────


@dataclass
class HeaderProfile:
    """
    A named set of HTTP headers simulating a specific browser/client type.
    """

    name: str
    user_agent: str
    accept: str = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
    accept_language: str = "en-US,en;q=0.9"
    accept_encoding: str = "gzip, deflate, br"
    extra: dict[str, str] = field(default_factory=dict)

    def to_headers(self) -> dict[str, str]:
        """Return header dict suitable for httpx/requests."""
        h: dict[str, str] = {
            "User-Agent": self.user_agent,
            "Accept": self.accept,
            "Accept-Language": self.accept_language,
            "Accept-Encoding": self.accept_encoding,
        }
        h.update(self.extra)
        return h


# ── Profile pool ──────────────────────────────────────────────────────────────

_PROFILES: dict[str, list[HeaderProfile]] = {
    "desktop_chrome": [
        HeaderProfile(
            name="desktop_chrome",
            user_agent=ua,
            accept="text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            accept_language="en-US,en;q=0.9",
            accept_encoding="gzip, deflate, br",
            extra={
                "Sec-Fetch-Dest": "document",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "none",
                "Sec-Fetch-User": "?1",
                "Upgrade-Insecure-Requests": "1",
            },
        )
        for ua in _CHROME_UAS
    ],
    "desktop_firefox": [
        HeaderProfile(
            name="desktop_firefox",
            user_agent=ua,
            accept="text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            accept_language="en-US,en;q=0.5",
            accept_encoding="gzip, deflate, br",
            extra={
                "Connection": "keep-alive",
                "Upgrade-Insecure-Requests": "1",
                "Sec-Fetch-Dest": "document",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "none",
            },
        )
        for ua in _FIREFOX_UAS
    ],
    "mobile_chrome": [
        HeaderProfile(
            name="mobile_chrome",
            user_agent=ua,
            accept="text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            accept_language="en-US,en;q=0.9",
            accept_encoding="gzip, deflate, br",
            extra={
                "Sec-Fetch-Dest": "document",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "none",
            },
        )
        for ua in _MOBILE_CHROME_UAS
    ],
    "api_json": [
        HeaderProfile(
            name="api_json",
            user_agent="Mozilla/5.0 (compatible; Scout/1.0; +https://scout.example.com)",
            accept="application/json, text/plain, */*",
            accept_language="en-US,en;q=0.9",
            accept_encoding="gzip, deflate, br",
            extra={"X-Requested-With": "XMLHttpRequest"},
        )
    ],
    "bot_mimic": [
        HeaderProfile(
            name="bot_mimic",
            user_agent="Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
            accept="*/*",
            accept_language="en",
            accept_encoding="gzip, deflate",
            extra={},
        )
    ],
}

# Profiles used in random rotation (exclude bot_mimic from default rotation)
_DEFAULT_ROTATION_POOL: list[str] = ["desktop_chrome", "desktop_firefox"]


# ── Resolver ──────────────────────────────────────────────────────────────────


class HeaderProfileResolver:
    """
    Resolves profile names to HTTP header dicts.

    Stateless: all methods are class-level.
    Phase 2: add profile scoring based on source health / block rates.
    """

    @classmethod
    def resolve(cls, profile_name: str | None = None) -> dict[str, str]:
        """
        Return a header dict for the given profile.

        If profile_name is None, selects randomly from _DEFAULT_ROTATION_POOL.
        Within a profile, individual UA variants are chosen randomly.
        """
        chosen_name = profile_name or random.choice(_DEFAULT_ROTATION_POOL)
        variants = _PROFILES.get(chosen_name)

        if not variants:
            logger.debug(
                "header_profile_not_found: '%s', falling back to desktop_chrome",
                chosen_name,
            )
            variants = _PROFILES["desktop_chrome"]

        profile = random.choice(variants)

        logger.debug(
            "header_profile_resolved: profile=%s ua=%s...",
            chosen_name, profile.user_agent[:40],
        )
        return profile.to_headers()

    @classmethod
    def get_user_agent(cls, profile_name: str | None = None) -> str:
        """Return only the User-Agent header value."""
        return cls.resolve(profile_name).get("User-Agent", "Scout/1.0")

    @classmethod
    def list_profiles(cls) -> list[str]:
        """Return available profile names."""
        return list(_PROFILES.keys())

    @classmethod
    def get_all_user_agents(cls, profile_name: str | None = None) -> list[str]:
        """Return all UA strings for a profile (useful for pre-screening)."""
        if profile_name:
            variants = _PROFILES.get(profile_name, [])
        else:
            variants = [v for pool in _PROFILES.values() for v in pool]
        return [p.user_agent for p in variants]

    @classmethod
    def is_valid_profile(cls, profile_name: str) -> bool:
        return profile_name in _PROFILES
