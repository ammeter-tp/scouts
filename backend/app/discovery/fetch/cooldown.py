"""
Cooldown Manager

Redis-backed cooldown tracking for per-source and per-domain fetch cooldowns.

When a source or domain enters cooldown, fetch requests targeting it are
deferred (status set to RETRY with appropriate delay).

State storage:
  - Redis: primary fast-path lookup (TTL-based key expiry)
  - DB (SourceHealthStats.cooldown_until): persistent visibility for dashboards
    and recovery after Redis restart.

Key patterns:
  cooldown:{source_id}:{domain}     → domain-scoped cooldown
  cooldown:{source_id}:_global      → source-level cooldown (domain=None)

Usage:
    mgr = get_cooldown_manager()
    mgr.set_cooldown("directory_stub", 300, domain="crunchbase.com")
    state = mgr.get_state("directory_stub", "crunchbase.com")
    if state.in_cooldown:
        print(f"Wait {state.remaining_seconds:.0f}s")
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

_KEY_PREFIX = "cooldown"
_GLOBAL_DOMAIN = "_global"


# ── State object ──────────────────────────────────────────────────────────────


@dataclass
class CooldownState:
    """Result of get_state()."""

    in_cooldown: bool
    remaining_seconds: float = 0.0
    cooldown_until_ts: float = 0.0   # Unix timestamp


# ── CooldownManager ───────────────────────────────────────────────────────────


class CooldownManager:
    """
    Manages source/domain cooldown state in Redis with DB persistence backup.

    All methods are safe to call when Redis is unavailable (graceful fallback).
    """

    def __init__(self, redis_client: Any | None = None) -> None:
        self._redis = redis_client

    # ── State queries ─────────────────────────────────────────────────────────

    def is_in_cooldown(
        self,
        source_id: str,
        domain: str | None = None,
    ) -> bool:
        """Fast check: is this source/domain currently in cooldown?"""
        if self._redis is None:
            return False
        key = self._key(source_id, domain)
        try:
            return bool(self._redis.exists(key))
        except Exception as exc:
            logger.debug("cooldown_check_error: key=%s error=%s", key, exc)
            return False

    def get_state(
        self,
        source_id: str,
        domain: str | None = None,
    ) -> CooldownState:
        """Return full cooldown state with remaining time."""
        if self._redis is None:
            return CooldownState(in_cooldown=False)

        key = self._key(source_id, domain)
        try:
            ttl = self._redis.ttl(key)
            if ttl > 0:
                until_ts = time.time() + ttl
                return CooldownState(
                    in_cooldown=True,
                    remaining_seconds=float(ttl),
                    cooldown_until_ts=until_ts,
                )
            return CooldownState(in_cooldown=False)
        except Exception as exc:
            logger.debug("cooldown_state_error: key=%s error=%s", key, exc)
            return CooldownState(in_cooldown=False)

    # ── State mutations ───────────────────────────────────────────────────────

    def set_cooldown(
        self,
        source_id: str,
        duration_seconds: int,
        domain: str | None = None,
    ) -> None:
        """
        Apply a cooldown for duration_seconds.

        If Redis is unavailable, logs the intent but does not raise.
        Caller should also persist to DB (SourceHealthService.apply_cooldown)
        for durability.
        """
        if not self._redis:
            logger.warning(
                "cooldown_redis_unavailable: source=%s domain=%s "
                "duration=%ds — cooldown not enforced (no Redis)",
                source_id, domain or "global", duration_seconds,
            )
            return

        key = self._key(source_id, domain)
        try:
            self._redis.setex(key, duration_seconds, "1")
            logger.warning(
                "cooldown_set: source=%s domain=%s duration=%ds key=%s",
                source_id, domain or "global", duration_seconds, key,
            )
        except Exception as exc:
            logger.error(
                "cooldown_set_error: source=%s domain=%s error=%s",
                source_id, domain or "global", exc,
            )

    def extend_cooldown(
        self,
        source_id: str,
        additional_seconds: int,
        domain: str | None = None,
    ) -> None:
        """Extend an existing cooldown or create a new one."""
        state = self.get_state(source_id, domain)
        total = int(state.remaining_seconds) + additional_seconds if state.in_cooldown else additional_seconds
        self.set_cooldown(source_id, total, domain)

    def clear_cooldown(
        self,
        source_id: str,
        domain: str | None = None,
    ) -> None:
        """Clear an active cooldown (manual recovery)."""
        if not self._redis:
            return
        key = self._key(source_id, domain)
        try:
            self._redis.delete(key)
            logger.info(
                "cooldown_cleared: source=%s domain=%s",
                source_id, domain or "global",
            )
        except Exception as exc:
            logger.error(
                "cooldown_clear_error: source=%s domain=%s error=%s",
                source_id, domain or "global", exc,
            )

    # ── Adaptive cooldown helpers ─────────────────────────────────────────────

    def apply_block_cooldown(
        self,
        source_id: str,
        duration_seconds: int,
        domain: str | None = None,
    ) -> None:
        """
        Apply block-triggered cooldown.
        Escalates if an existing cooldown is already active (backoff on top of backoff).
        """
        state = self.get_state(source_id, domain)
        if state.in_cooldown:
            # Already in cooldown — escalate
            new_duration = int(min(state.remaining_seconds + duration_seconds, 3600))
            logger.warning(
                "cooldown_escalated: source=%s domain=%s "
                "existing=%.0fs additional=%ds new=%ds",
                source_id, domain or "global",
                state.remaining_seconds, duration_seconds, new_duration,
            )
            self.set_cooldown(source_id, new_duration, domain)
        else:
            self.set_cooldown(source_id, duration_seconds, domain)

    # ── Private ───────────────────────────────────────────────────────────────

    @staticmethod
    def _key(source_id: str, domain: str | None) -> str:
        domain_part = domain.replace(":", "_") if domain else _GLOBAL_DOMAIN
        return f"{_KEY_PREFIX}:{source_id}:{domain_part}"


# ── Redis connection helper ───────────────────────────────────────────────────


def _get_cooldown_redis() -> Any | None:
    """Return Redis client or None if unavailable."""
    try:
        import redis as redis_lib
        from app.core.config import settings

        client = redis_lib.from_url(
            settings.REDIS_URL,
            socket_connect_timeout=1,
            socket_timeout=1,
            decode_responses=False,
        )
        client.ping()
        return client
    except Exception:
        return None


# ── Module singleton ──────────────────────────────────────────────────────────

_manager: CooldownManager | None = None
_sentinel = object()


def get_cooldown_manager(redis_client: Any | None = _sentinel) -> CooldownManager:
    """
    Return module-level CooldownManager.
    Pass redis_client=None to force no-Redis mode (useful in tests).
    """
    global _manager
    if redis_client is not _sentinel:
        return CooldownManager(redis_client=redis_client)
    if _manager is None:
        _manager = CooldownManager(redis_client=_get_cooldown_redis())
    return _manager
