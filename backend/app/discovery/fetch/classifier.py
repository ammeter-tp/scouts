"""
Fetch Response Classifier

Classifies HTTP responses and exceptions into structured outcomes.

Design:
- Source adapters classify for discovery-domain semantics (AdapterError)
- This classifier works at the fetch-layer level: success/blocked/error/retry
- No source-specific logic here
- Anti-ban detection provides Phase 1 baseline + extension points for Phase 2

Error type hierarchy (drives cooldown and backoff decisions):
  RATE_LIMITED   → 429 or explicit rate-limit signal (short cooldown, retry OK)
  BLOCKED        → 403/407 or body-based block (longer cooldown, may need proxy)
  TIMEOUT        → connect/read timeout (retry with backoff)
  NETWORK_ERROR  → DNS / connection error (retry with backoff)
  HTTP_ERROR     → 4xx/5xx not covered above (depends on code)
  EMPTY_RESPONSE → 200 with empty body (stub sources OK; real sites: suspicious)
  PARSE_FAILURE  → response received but adapter cannot parse it
  COOLDOWN       → pre-execution denial: source in cooldown (synthetic, not HTTP)
  UNKNOWN        → catch-all

Phase 2 extension points (marked with TODO):
- Content fingerprinting for Cloudflare / DataDome / Akamai detection
- TLS JA3 fingerprint analysis
- Redirect chain analysis (cookie wall detection)
- Response timing anomaly detection
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)


class FetchErrorType(str, Enum):
    TIMEOUT = "timeout"
    NETWORK_ERROR = "network_error"
    HTTP_ERROR = "http_error"           # generic 4xx / 5xx
    RATE_LIMITED = "rate_limited"       # 429 or explicit throttle signal
    BLOCKED = "blocked"                 # 403/407 or body-level block detection
    EMPTY_RESPONSE = "empty_response"   # 200 but zero bytes
    PARSE_FAILURE = "parse_failure"     # response received, adapter cannot parse
    COOLDOWN = "cooldown"               # synthetic: pre-execution denied (cooldown)
    NOT_IMPLEMENTED = "not_implemented" # browser fetch required but not available
    UNKNOWN = "unknown"


@dataclass
class ClassifiedResponse:
    """
    Outcome of ResponseClassifier.classify_http() / classify_exception().
    Consumed by FetchService to drive persistence, retry, and anti-ban decisions.
    """

    success: bool
    blocked: bool
    retry_recommended: bool
    error_type: str | None        # FetchErrorType value or None on success
    error_message: str | None
    status_code: int | None
    body_size: int
    # Suggested backoff / cooldown duration hint (seconds, 0 = use policy default)
    suggested_wait_seconds: int = 0


# ── HTTP status code routing ──────────────────────────────────────────────────

#: Transient server-side errors — retry with backoff
_TRANSIENT_STATUS_CODES: frozenset[int] = frozenset({500, 502, 503, 504, 520, 521, 522, 524})

#: Hard block indicators — longer cooldown, may need proxy rotation
_HARD_BLOCK_STATUS_CODES: frozenset[int] = frozenset({403, 407})

# Phase 1: body-level block detection patterns
# Phase 2: extend with Cloudflare/DataDome/Akamai fingerprinting
_BLOCKED_BODY_PATTERNS: tuple[bytes, ...] = (
    b"access denied",
    b"please enable javascript",
    b"enable javascript and cookies",
    b"verifying you are human",
    b"cf-browser-verification",
    b"just a moment",
    b"unusual traffic",
    b"automated queries",
    b"ddos protection",
    b"please wait while we check",
    b"captcha",
    b"robot or human",
)

# Retry-After header names (case-insensitive check done at call site)
_RETRY_AFTER_HEADERS = ("retry-after", "x-ratelimit-reset", "x-rate-limit-reset")


class ResponseClassifier:
    """
    Stateless HTTP response + exception classifier.
    All methods are class-level; no instance state.

    Drives: retry decisions, cooldown triggers, source health updates.
    """

    @classmethod
    def classify_http(
        cls,
        status_code: int,
        headers: dict[str, str],
        body: bytes,
        latency_ms: int = 0,
        source_url: str = "",
    ) -> ClassifiedResponse:
        """
        Classify a completed HTTP response into a structured outcome.

        Status routing:
          200-299           → success (body-level block check applied)
          429               → RATE_LIMITED (retry with suggested wait from Retry-After)
          403, 407          → BLOCKED (hard block, longer cooldown)
          500,502,503,504   → transient HTTP_ERROR (retry recommended)
          other 4xx         → HTTP_ERROR (no retry)
          other 5xx         → HTTP_ERROR (retry)
        """
        body_size = len(body)
        norm_headers = {k.lower(): v for k, v in headers.items()}

        # ── 429 Rate Limited ───────────────────────────────────────────────
        if status_code == 429:
            wait = cls._parse_retry_after(norm_headers)
            return ClassifiedResponse(
                success=False,
                blocked=False,
                retry_recommended=True,
                error_type=FetchErrorType.RATE_LIMITED.value,
                error_message=f"Rate limited: HTTP 429",
                status_code=429,
                body_size=body_size,
                suggested_wait_seconds=wait,
            )

        # ── Hard block (403, 407) ──────────────────────────────────────────
        if status_code in _HARD_BLOCK_STATUS_CODES:
            return ClassifiedResponse(
                success=False,
                blocked=True,
                retry_recommended=False,   # needs proxy rotation, not simple retry
                error_type=FetchErrorType.BLOCKED.value,
                error_message=f"Access blocked: HTTP {status_code}",
                status_code=status_code,
                body_size=body_size,
            )

        # ── Transient server errors ────────────────────────────────────────
        if status_code in _TRANSIENT_STATUS_CODES:
            return ClassifiedResponse(
                success=False,
                blocked=False,
                retry_recommended=True,
                error_type=FetchErrorType.HTTP_ERROR.value,
                error_message=f"Transient server error: HTTP {status_code}",
                status_code=status_code,
                body_size=body_size,
            )

        # ── Other non-2xx ──────────────────────────────────────────────────
        if not (200 <= status_code < 300):
            retry = status_code >= 500  # only 5xx not already handled
            return ClassifiedResponse(
                success=False,
                blocked=False,
                retry_recommended=retry,
                error_type=FetchErrorType.HTTP_ERROR.value,
                error_message=f"HTTP error: {status_code}",
                status_code=status_code,
                body_size=body_size,
            )

        # ── 2xx — check for body-level blocks ─────────────────────────────
        body_lower = body[:2048].lower() if body else b""
        if body_lower and cls._body_looks_blocked(body_lower):
            return ClassifiedResponse(
                success=False,
                blocked=True,
                retry_recommended=True,
                error_type=FetchErrorType.BLOCKED.value,
                error_message="Body-level anti-scraping block detected",
                status_code=status_code,
                body_size=body_size,
            )

        # ── Empty body (stubs return 200 + empty; real sites: suspicious) ─
        if body_size == 0:
            # Phase 1: treat as success (stubs are correct; real HTTP failures
            # will have non-2xx codes). Phase 2: add heuristic for WAF silent block.
            return ClassifiedResponse(
                success=True,
                blocked=False,
                retry_recommended=False,
                error_type=None,
                error_message=None,
                status_code=status_code,
                body_size=0,
            )

        # ── Clean success ──────────────────────────────────────────────────
        return ClassifiedResponse(
            success=True,
            blocked=False,
            retry_recommended=False,
            error_type=None,
            error_message=None,
            status_code=status_code,
            body_size=body_size,
        )

    @classmethod
    def classify_exception(cls, exc: Exception) -> ClassifiedResponse:
        """Classify a Python exception from the HTTP client."""
        exc_str = str(exc)
        exc_type = type(exc).__name__.lower()

        # httpx-specific exception names (most common in this stack)
        if any(k in exc_type for k in ("timeout", "timedout", "readtimeout", "connecttimeout")):
            return ClassifiedResponse(
                success=False,
                blocked=False,
                retry_recommended=True,
                error_type=FetchErrorType.TIMEOUT.value,
                error_message=f"Request timed out: {exc_str}",
                status_code=None,
                body_size=0,
                suggested_wait_seconds=10,
            )

        if any(k in exc_type for k in ("connect", "network", "ssl", "socket", "remotedisconnected")):
            return ClassifiedResponse(
                success=False,
                blocked=False,
                retry_recommended=True,
                error_type=FetchErrorType.NETWORK_ERROR.value,
                error_message=f"Network error: {exc_str}",
                status_code=None,
                body_size=0,
            )

        return ClassifiedResponse(
            success=False,
            blocked=False,
            retry_recommended=True,
            error_type=FetchErrorType.UNKNOWN.value,
            error_message=f"{exc_type}: {exc_str}",
            status_code=None,
            body_size=0,
        )

    @classmethod
    def classify_stub(cls) -> ClassifiedResponse:
        """
        Classification for stub/synthetic responses (no real HTTP).
        Always succeeds with zero bytes.
        """
        return ClassifiedResponse(
            success=True,
            blocked=False,
            retry_recommended=False,
            error_type=None,
            error_message=None,
            status_code=200,
            body_size=0,
        )

    @classmethod
    def classify_denied(cls, deny_reason: str, wait_seconds: float) -> ClassifiedResponse:
        """
        Synthetic classification for pre-execution denials (rate limit / cooldown).
        Not persisted to DB — used only as a return value signal.
        """
        error_type = (
            FetchErrorType.RATE_LIMITED.value
            if deny_reason == "rate_limited"
            else FetchErrorType.COOLDOWN.value
        )
        return ClassifiedResponse(
            success=False,
            blocked=deny_reason == "cooldown",
            retry_recommended=True,
            error_type=error_type,
            error_message=f"Request denied: {deny_reason} (wait {wait_seconds:.0f}s)",
            status_code=429 if deny_reason == "rate_limited" else None,
            body_size=0,
            suggested_wait_seconds=int(wait_seconds) or 30,
        )

    # ── Private helpers ───────────────────────────────────────────────────────

    @classmethod
    def _body_looks_blocked(cls, body_lower: bytes) -> bool:
        """
        Phase 1: scan first 2KB of body for known blocking signatures.
        Phase 2: add content fingerprinting, JS challenge analysis.

        TODO Phase 2: detect DataDome, Akamai Bot Manager, Cloudflare patterns
        TODO Phase 2: track which patterns trigger at which domains (for health stats)
        """
        for pattern in _BLOCKED_BODY_PATTERNS:
            if pattern in body_lower:
                return True
        return False

    @classmethod
    def _parse_retry_after(cls, norm_headers: dict[str, str]) -> int:
        """
        Extract Retry-After or rate limit reset time from response headers.
        Returns suggested wait in seconds (0 if not found).
        """
        for header in _RETRY_AFTER_HEADERS:
            value = norm_headers.get(header)
            if value:
                try:
                    return int(float(value))
                except (ValueError, TypeError):
                    pass
        return 0
