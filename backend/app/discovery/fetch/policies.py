"""
Anti-Ban Policy Configuration

Defines per-source fetch policies covering rate limits, cooldowns, retry
behaviour, header preferences, and browser requirements.

Resolution priority (highest to lowest):
  1. Source adapter's declared RatePolicyHint
  2. Environment / settings overrides (FETCH_DEFAULT_RPM, etc.)
  3. Hardcoded conservative defaults

Usage:
    policy = PolicyResolver.get_policy("directory_stub")
    delay = PolicyResolver.compute_backoff_seconds(policy, attempt=2, error_type="blocked")
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

# ── Conservative defaults (safe for unknown sources) ─────────────────────────

_DEFAULT_RPM: int = 10          # requests per minute
_DEFAULT_RPH: int = 200         # requests per hour
_DEFAULT_MIN_DELAY_MS: int = 2_000   # ms between consecutive requests
_DEFAULT_BACKOFF_BASE: int = 30      # base backoff seconds
_DEFAULT_BACKOFF_MAX: int = 600      # 10 minutes cap
_DEFAULT_BACKOFF_MULTIPLIER: float = 2.0
_DEFAULT_BLOCK_COOLDOWN: int = 300       # 5 min on suspected block
_DEFAULT_RL_COOLDOWN: int = 90          # 90 s on 429
_DEFAULT_TIMEOUT_COOLDOWN: int = 120    # 2 min on repeated timeouts
_DEFAULT_TIMEOUT_THRESHOLD: int = 3    # consecutive timeouts before cooldown
_DEFAULT_MAX_RETRIES: int = 3


# ── Policy dataclass ──────────────────────────────────────────────────────────


@dataclass
class AntiBanPolicy:
    """
    Full anti-ban execution policy for one source.

    All duration fields are in seconds unless suffixed with _ms.
    Headers/UA defaults are resolved by HeaderProfileResolver when None.
    """

    source_id: str

    # ── Rate limiting ─────────────────────────────────────────────────────────
    requests_per_minute: int = _DEFAULT_RPM
    requests_per_hour: int = _DEFAULT_RPH
    min_delay_between_requests_ms: int = _DEFAULT_MIN_DELAY_MS

    # ── Cooldown triggers ─────────────────────────────────────────────────────
    cooldown_on_block: int = _DEFAULT_BLOCK_COOLDOWN
    cooldown_on_rate_limit: int = _DEFAULT_RL_COOLDOWN
    cooldown_on_repeated_timeout: int = _DEFAULT_TIMEOUT_COOLDOWN
    # Number of consecutive timeouts before domain-level cooldown kicks in
    timeout_threshold: int = _DEFAULT_TIMEOUT_THRESHOLD

    # ── Backoff ───────────────────────────────────────────────────────────────
    backoff_base_seconds: int = _DEFAULT_BACKOFF_BASE
    backoff_max_seconds: int = _DEFAULT_BACKOFF_MAX
    backoff_multiplier: float = _DEFAULT_BACKOFF_MULTIPLIER

    # ── Retry ─────────────────────────────────────────────────────────────────
    max_retries: int = _DEFAULT_MAX_RETRIES

    # ── Headers / UA (None = random rotation) ────────────────────────────────
    headers_profile: str | None = None

    # ── Proxy ─────────────────────────────────────────────────────────────────
    requires_rotating_proxy: bool = False

    # ── Browser ───────────────────────────────────────────────────────────────
    # True if source requires full browser rendering (Phase 2)
    requires_browser: bool = False


# ── Policy resolver ───────────────────────────────────────────────────────────


class PolicyResolver:
    """
    Resolves AntiBanPolicy for a given source_id.
    Merges adapter hints, settings overrides, and defaults.
    """

    @classmethod
    def get_policy(cls, source_id: str) -> AntiBanPolicy:
        """
        Build AntiBanPolicy by merging:
          1. Hardcoded defaults
          2. Settings-level overrides
          3. Adapter RatePolicyHint
        """
        policy = AntiBanPolicy(source_id=source_id)

        # 1. Settings overrides (permissive error handling)
        try:
            from app.core.config import settings

            if hasattr(settings, "FETCH_DEFAULT_RPM"):
                policy.requests_per_minute = int(settings.FETCH_DEFAULT_RPM)
            if hasattr(settings, "FETCH_DEFAULT_RPH"):
                policy.requests_per_hour = int(settings.FETCH_DEFAULT_RPH)
            if hasattr(settings, "FETCH_BLOCK_COOLDOWN_SECONDS"):
                policy.cooldown_on_block = int(settings.FETCH_BLOCK_COOLDOWN_SECONDS)
            if hasattr(settings, "FETCH_RL_COOLDOWN_SECONDS"):
                policy.cooldown_on_rate_limit = int(settings.FETCH_RL_COOLDOWN_SECONDS)
            if hasattr(settings, "FETCH_BACKOFF_BASE_SECONDS"):
                policy.backoff_base_seconds = int(settings.FETCH_BACKOFF_BASE_SECONDS)
            if hasattr(settings, "FETCH_MAX_RETRIES"):
                policy.max_retries = int(settings.FETCH_MAX_RETRIES)
            if hasattr(settings, "FETCH_HEADERS_PROFILE"):
                policy.headers_profile = settings.FETCH_HEADERS_PROFILE or None
        except Exception:
            pass

        # 2. Adapter RatePolicyHint (most specific — overrides settings defaults)
        try:
            from app.discovery.adapters.factory import AdapterFactory

            adapter = AdapterFactory.get(source_id)
            hint = adapter.rate_policy
            caps = adapter.capabilities

            if hint.requests_per_minute is not None:
                policy.requests_per_minute = hint.requests_per_minute
            if hint.requests_per_day is not None:
                # Convert to per-hour approximation
                policy.requests_per_hour = min(
                    policy.requests_per_hour,
                    hint.requests_per_day // 24 + 1,
                )
            if hint.min_delay_between_requests_ms:
                policy.min_delay_between_requests_ms = hint.min_delay_between_requests_ms
            if hint.requires_rotating_proxy:
                policy.requires_rotating_proxy = True
            if caps.requires_browser_rendering:
                policy.requires_browser = True

        except KeyError:
            # Adapter not registered — use defaults already set
            logger.debug("policy_resolver: adapter '%s' not found, using defaults", source_id)
        except Exception as exc:
            logger.debug("policy_resolver: adapter lookup error for '%s': %s", source_id, exc)

        return policy

    @classmethod
    def compute_backoff_seconds(
        cls,
        policy: AntiBanPolicy,
        attempt: int,
        error_type: str | None = None,
    ) -> int:
        """
        Compute retry delay in seconds using exponential backoff.

        Blocked / rate-limited errors use a stronger base.
        `attempt` is 1-based (first retry = attempt 1).
        """
        from app.discovery.fetch.classifier import FetchErrorType

        base = policy.backoff_base_seconds

        # Escalate base for high-severity errors
        if error_type == FetchErrorType.BLOCKED.value:
            # Block = likely IP-level action — use cooldown-derived delay
            base = max(base, policy.cooldown_on_block // 4)
        elif error_type == FetchErrorType.RATE_LIMITED.value:
            base = max(base, policy.cooldown_on_rate_limit // 2)
        elif error_type == FetchErrorType.TIMEOUT.value:
            base = max(base, 15)
        elif error_type in (
            FetchErrorType.NETWORK_ERROR.value,
            FetchErrorType.UNKNOWN.value,
        ):
            base = max(base, 10)

        delay = float(base) * (policy.backoff_multiplier ** max(0, attempt - 1))
        capped = min(delay, float(policy.backoff_max_seconds))

        logger.debug(
            "backoff_computed: source=%s attempt=%d error=%s delay=%.0fs",
            policy.source_id, attempt, error_type or "none", capped,
        )
        return int(capped)
