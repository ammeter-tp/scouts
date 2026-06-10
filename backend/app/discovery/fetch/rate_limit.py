"""
Domain Rate Limiter

Redis-backed sliding window rate limiter for per-domain/per-source throttling.

Algorithm: Sliding window using Redis sorted sets.
  Key:    rl:m:{source_id}:{domain}    (per-minute window)
          rl:h:{source_id}:{domain}    (per-hour window)
  Member: random UUID string (unique per request)
  Score:  Unix timestamp (float)

Operation per check:
  1. ZREMRANGEBYSCORE  — evict expired entries from the window
  2. ZADD             — tentatively add current request
  3. ZCARD            — count requests in window
  4. EXPIRE           — refresh key TTL
  5. If over limit: ZREM the tentative entry, compute wait time

Fallback: In-memory store for environments where Redis is unavailable
(development without Redis, CI tests).  Not persistent or distributed.

Usage:
    limiter = get_rate_limiter()
    result = limiter.check_and_consume("directory_stub", "example.com", requests_per_minute=5)
    if not result.allowed:
        print(f"Wait {result.wait_seconds:.1f}s")
"""
from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from threading import Lock
from typing import Any

logger = logging.getLogger(__name__)


# ── Result type ───────────────────────────────────────────────────────────────


@dataclass
class RateLimitResult:
    """Outcome of check_and_consume()."""

    allowed: bool
    wait_seconds: float = 0.0
    current_count: int = 0
    limit: int = 0
    window_seconds: int = 60


# ── Redis-backed implementation ───────────────────────────────────────────────


class DomainRateLimiter:
    """
    Thread-safe, Redis-backed sliding window rate limiter.

    Instantiate with a Redis client or rely on the module singleton.
    Pass redis_client=None to use the in-memory fallback (test/dev).
    """

    def __init__(self, redis_client: Any | None = None) -> None:
        self._redis = redis_client
        self._fallback = _InMemoryRateLimiter()

    def check_and_consume(
        self,
        source_id: str,
        domain: str,
        requests_per_minute: int = 10,
        requests_per_hour: int | None = None,
    ) -> RateLimitResult:
        """
        Check rate limit and consume a slot if allowed.

        Checks per-minute window first; if that passes and requests_per_hour is
        set, checks the hourly window too.

        Returns RateLimitResult with allowed=True if both windows permit.
        """
        if self._redis is None:
            return self._fallback.check_and_consume(
                source_id, domain, requests_per_minute
            )

        # Per-minute check
        minute_result = self._sliding_window(
            key=f"rl:m:{source_id}:{_safe_domain(domain)}",
            limit=requests_per_minute,
            window_seconds=60,
        )
        if not minute_result.allowed:
            logger.info(
                "rate_limit_denied: source=%s domain=%s window=minute "
                "count=%d limit=%d wait=%.1fs",
                source_id, domain,
                minute_result.current_count, minute_result.limit,
                minute_result.wait_seconds,
            )
            return minute_result

        # Per-hour check (optional)
        if requests_per_hour is not None:
            hour_result = self._sliding_window(
                key=f"rl:h:{source_id}:{_safe_domain(domain)}",
                limit=requests_per_hour,
                window_seconds=3600,
            )
            if not hour_result.allowed:
                logger.info(
                    "rate_limit_denied: source=%s domain=%s window=hour "
                    "count=%d limit=%d wait=%.1fs",
                    source_id, domain,
                    hour_result.current_count, hour_result.limit,
                    hour_result.wait_seconds,
                )
                return hour_result

        return minute_result

    def get_current_count(
        self,
        source_id: str,
        domain: str,
        window_seconds: int = 60,
    ) -> int:
        """Return current request count in the sliding window (read-only)."""
        if self._redis is None:
            return self._fallback.get_count(source_id, domain)
        key = f"rl:m:{source_id}:{_safe_domain(domain)}"
        now = time.time()
        try:
            self._redis.zremrangebyscore(key, 0, now - window_seconds)
            return self._redis.zcard(key) or 0
        except Exception:
            return 0

    def reset(self, source_id: str, domain: str) -> None:
        """Clear rate limit keys for a source/domain (admin/recovery)."""
        if self._redis is None:
            self._fallback.reset(source_id, domain)
            return
        d = _safe_domain(domain)
        try:
            self._redis.delete(f"rl:m:{source_id}:{d}")
            self._redis.delete(f"rl:h:{source_id}:{d}")
        except Exception as exc:
            logger.warning("rate_limiter_reset_error: %s", exc)

    # ── Private ───────────────────────────────────────────────────────────────

    def _sliding_window(
        self,
        key: str,
        limit: int,
        window_seconds: int,
    ) -> RateLimitResult:
        """Core sliding window logic using a Redis sorted set."""
        now = time.time()
        window_start = now - window_seconds
        member = str(uuid.uuid4())

        try:
            pipe = self._redis.pipeline()
            pipe.zremrangebyscore(key, 0, window_start)
            pipe.zadd(key, {member: now})
            pipe.zcard(key)
            pipe.expire(key, window_seconds + 10)
            results = pipe.execute()

            current_count: int = results[2] or 0

            if current_count > limit:
                # Over limit — undo the tentative add
                self._redis.zrem(key, member)

                # Compute wait time until the oldest entry expires
                oldest = self._redis.zrange(key, 0, 0, withscores=True)
                if oldest:
                    wait = oldest[0][1] + window_seconds - now
                else:
                    wait = float(window_seconds)

                return RateLimitResult(
                    allowed=False,
                    wait_seconds=max(0.1, wait),
                    current_count=current_count,
                    limit=limit,
                    window_seconds=window_seconds,
                )

            return RateLimitResult(
                allowed=True,
                current_count=current_count,
                limit=limit,
                window_seconds=window_seconds,
            )

        except Exception as exc:
            # Redis unavailable — fail open (allow the request)
            logger.warning(
                "rate_limiter_redis_error: key=%s error=%s — allowing request",
                key, exc,
            )
            return RateLimitResult(allowed=True, limit=limit)


# ── In-memory fallback ────────────────────────────────────────────────────────


class _InMemoryRateLimiter:
    """
    Non-distributed in-memory rate limiter.
    Used when Redis is unavailable (CI, unit tests).
    Stores timestamps per (source_id, domain) key.
    """

    def __init__(self) -> None:
        self._store: dict[str, list[float]] = {}
        self._lock = Lock()

    def check_and_consume(
        self,
        source_id: str,
        domain: str,
        requests_per_minute: int,
    ) -> RateLimitResult:
        key = f"{source_id}:{domain}"
        now = time.time()
        cutoff = now - 60.0

        with self._lock:
            timestamps = self._store.get(key, [])
            # Evict expired
            timestamps = [t for t in timestamps if t > cutoff]

            if len(timestamps) >= requests_per_minute:
                wait = timestamps[0] + 60.0 - now
                self._store[key] = timestamps
                return RateLimitResult(
                    allowed=False,
                    wait_seconds=max(0.1, wait),
                    current_count=len(timestamps),
                    limit=requests_per_minute,
                )

            timestamps.append(now)
            self._store[key] = timestamps
            return RateLimitResult(
                allowed=True,
                current_count=len(timestamps),
                limit=requests_per_minute,
            )

    def get_count(self, source_id: str, domain: str) -> int:
        key = f"{source_id}:{domain}"
        now = time.time()
        with self._lock:
            return sum(1 for t in self._store.get(key, []) if t > now - 60)

    def reset(self, source_id: str, domain: str) -> None:
        key = f"{source_id}:{domain}"
        with self._lock:
            self._store.pop(key, None)


# ── Redis connection helper ───────────────────────────────────────────────────


def _get_redis_client() -> Any | None:
    """Return a connected Redis client or None if unavailable."""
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


def _safe_domain(domain: str) -> str:
    """Sanitize domain for use as part of a Redis key."""
    return domain.replace(":", "_").replace(" ", "_") or "_global"


# ── Module singleton ──────────────────────────────────────────────────────────

_limiter: DomainRateLimiter | None = None
_rl_sentinel = object()


def get_rate_limiter(redis_client: Any = _rl_sentinel) -> DomainRateLimiter:
    """
    Return module-level DomainRateLimiter.
    Pass redis_client=None to force in-memory fallback (useful in tests).
    """
    global _limiter
    if redis_client is not _rl_sentinel:
        return DomainRateLimiter(redis_client=redis_client)
    if _limiter is None:
        _limiter = DomainRateLimiter(redis_client=_get_redis_client())
    return _limiter
