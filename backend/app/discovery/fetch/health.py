"""
Source Health Stats — model and service.

Tracks per-source and per-domain operational health metrics.
Updated automatically after every fetch execution.

Design:
- One row per (source_id, domain) — domain=None means source-level aggregate.
- Counters are cumulative within the current window_start..now range.
- health_status is recomputed from counters on every update.
- cooldown_until is set by CooldownManager and reflected here for DB queries.
- SourceHealthService is stateless: all state is in DB + Redis (via CooldownManager).
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from enum import Enum

from sqlalchemy import DateTime, Float, ForeignKey, Integer, String, text
from sqlalchemy.orm import Mapped, Session, mapped_column

from app.db.base import Base

logger = logging.getLogger(__name__)


# ── Enumerations ──────────────────────────────────────────────────────────────


class SourceHealthStatus(str, Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    COOLDOWN = "cooldown"
    PAUSED = "paused"     # manual admin override


# Thresholds for health state transitions
_DEGRADE_THRESHOLD = 0.25   # bad_rate ≥ 25% → DEGRADED
_RECOVER_THRESHOLD = 0.10   # bad_rate < 10% after DEGRADED → HEALTHY
_MIN_SAMPLES = 5             # minimum requests before applying rate logic


# ── Model ─────────────────────────────────────────────────────────────────────


class SourceHealthStats(Base):
    """
    Operational health record for a (source_id, domain) pair.

    domain=None → source-level aggregation across all domains.
    domain="example.com" → domain-scoped tracking for fine-grained cooldown.

    Unique by (source_id, COALESCE(domain, '')).
    """

    __tablename__ = "source_health_stats"

    id: Mapped[uuid.UUID] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    source_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    # None = source-level; populated = domain-level
    domain: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)

    # Observation window boundaries (reset periodically in Phase 3)
    window_start: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    window_end: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    # Counters (cumulative since window_start)
    total_requests: Mapped[int] = mapped_column(
        Integer, default=0, nullable=False, server_default="0"
    )
    successful_requests: Mapped[int] = mapped_column(
        Integer, default=0, nullable=False, server_default="0"
    )
    failed_requests: Mapped[int] = mapped_column(
        Integer, default=0, nullable=False, server_default="0"
    )
    blocked_requests: Mapped[int] = mapped_column(
        Integer, default=0, nullable=False, server_default="0"
    )
    timeout_requests: Mapped[int] = mapped_column(
        Integer, default=0, nullable=False, server_default="0"
    )
    parse_failures: Mapped[int] = mapped_column(
        Integer, default=0, nullable=False, server_default="0"
    )

    # Latency EMA (exponential moving average, updates on each success)
    avg_latency_ms: Mapped[float | None] = mapped_column(Float, nullable=True)

    # State
    health_status: Mapped[str] = mapped_column(
        String(50),
        default=SourceHealthStatus.HEALTHY.value,
        nullable=False,
        server_default="healthy",
        index=True,
    )
    # When a cooldown is active, this field stores the expiry timestamp
    cooldown_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )

    # Audit timestamps
    last_success_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_failure_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_blocked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
        nullable=False,
    )


# ── SourceHealthService ───────────────────────────────────────────────────────


class SourceHealthService:
    """
    Stateless service for reading and updating SourceHealthStats.

    All methods accept a DB Session and perform in-process updates.
    Thread-safety is provided by SQLAlchemy's per-session isolation.

    Phase 3: move to dedicated health worker for high-throughput scenarios.
    """

    # EMA smoothing factor: new_avg = α * latency + (1-α) * old_avg
    _LATENCY_EMA_ALPHA = 0.15

    # ── Read ──────────────────────────────────────────────────────────────────

    @staticmethod
    def get_or_create(
        db: Session,
        source_id: str,
        domain: str | None = None,
    ) -> SourceHealthStats:
        """Return existing stats row or create a fresh one."""
        stats = (
            db.query(SourceHealthStats)
            .filter(
                SourceHealthStats.source_id == source_id,
                SourceHealthStats.domain == domain,
            )
            .first()
        )
        if stats is None:
            stats = SourceHealthStats(
                source_id=source_id,
                domain=domain,
                health_status=SourceHealthStatus.HEALTHY.value,
                window_start=datetime.utcnow(),
            )
            db.add(stats)
            db.flush()
            logger.debug(
                "source_health_created: source=%s domain=%s",
                source_id, domain or "global",
            )
        return stats

    @staticmethod
    def is_in_cooldown(
        db: Session,
        source_id: str,
        domain: str | None = None,
    ) -> bool:
        """Fast DB-level cooldown check (no Redis required)."""
        stats = SourceHealthService.get_or_create(db, source_id, domain)
        if stats.cooldown_until is None:
            return False
        now = datetime.utcnow()
        return stats.cooldown_until > now

    # ── Write ─────────────────────────────────────────────────────────────────

    @staticmethod
    def record_success(
        db: Session,
        source_id: str,
        domain: str | None,
        latency_ms: int,
    ) -> SourceHealthStats:
        """Record a successful fetch. Updates counters and EMA latency."""
        stats = SourceHealthService.get_or_create(db, source_id, domain)
        now = datetime.utcnow()

        stats.total_requests += 1
        stats.successful_requests += 1
        stats.last_success_at = now
        stats.updated_at = now

        # EMA latency update
        alpha = SourceHealthService._LATENCY_EMA_ALPHA
        if stats.avg_latency_ms is None:
            stats.avg_latency_ms = float(latency_ms)
        else:
            stats.avg_latency_ms = (
                alpha * latency_ms + (1.0 - alpha) * stats.avg_latency_ms
            )

        # If a cooldown expired naturally, clear the field
        if stats.cooldown_until and stats.cooldown_until <= now:
            stats.cooldown_until = None

        SourceHealthService._recompute_status(stats, now)
        db.flush()

        logger.debug(
            "health_success: source=%s domain=%s latency=%dms status=%s",
            source_id, domain or "global", latency_ms, stats.health_status,
        )
        return stats

    @staticmethod
    def record_failure(
        db: Session,
        source_id: str,
        domain: str | None,
        error_type: str,
        latency_ms: int = 0,
    ) -> SourceHealthStats:
        """Record a fetch failure. Increments appropriate counters."""
        from app.discovery.fetch.classifier import FetchErrorType

        stats = SourceHealthService.get_or_create(db, source_id, domain)
        now = datetime.utcnow()

        stats.total_requests += 1
        stats.last_failure_at = now
        stats.updated_at = now

        if error_type in (
            FetchErrorType.BLOCKED.value,
            FetchErrorType.RATE_LIMITED.value,
        ):
            stats.blocked_requests += 1
            stats.last_blocked_at = now
        elif error_type == FetchErrorType.TIMEOUT.value:
            stats.timeout_requests += 1
        elif error_type == FetchErrorType.PARSE_FAILURE.value:
            stats.parse_failures += 1
        else:
            stats.failed_requests += 1

        SourceHealthService._recompute_status(stats, now)
        db.flush()

        logger.debug(
            "health_failure: source=%s domain=%s error_type=%s status=%s",
            source_id, domain or "global", error_type, stats.health_status,
        )
        return stats

    @staticmethod
    def apply_cooldown(
        db: Session,
        source_id: str,
        domain: str | None,
        duration_seconds: int,
    ) -> SourceHealthStats:
        """Persist a cooldown expiry timestamp to the health record."""
        stats = SourceHealthService.get_or_create(db, source_id, domain)
        now = datetime.utcnow()
        stats.cooldown_until = now + timedelta(seconds=duration_seconds)
        stats.health_status = SourceHealthStatus.COOLDOWN.value
        stats.updated_at = now
        db.flush()

        logger.warning(
            "cooldown_persisted: source=%s domain=%s duration=%ds until=%s",
            source_id, domain or "global",
            duration_seconds,
            stats.cooldown_until.isoformat(),
        )
        return stats

    @staticmethod
    def clear_cooldown(
        db: Session,
        source_id: str,
        domain: str | None = None,
    ) -> SourceHealthStats:
        """Clear an active cooldown. Used after manual intervention."""
        stats = SourceHealthService.get_or_create(db, source_id, domain)
        stats.cooldown_until = None
        stats.updated_at = datetime.utcnow()
        SourceHealthService._recompute_status(stats, datetime.utcnow())
        db.flush()
        return stats

    @staticmethod
    def record_parse_failure(
        db: Session,
        source_id: str,
        domain: str | None = None,
    ) -> SourceHealthStats:
        """Record an adapter-level parse failure (response received but malformed)."""
        stats = SourceHealthService.get_or_create(db, source_id, domain)
        stats.parse_failures += 1
        stats.updated_at = datetime.utcnow()
        db.flush()
        return stats

    # ── Private ───────────────────────────────────────────────────────────────

    @staticmethod
    def _recompute_status(stats: SourceHealthStats, now: datetime) -> None:
        """
        Recompute health_status from counters and cooldown state.

        Called after every counter update.
        Does NOT commit — caller is responsible.
        """
        # Explicit cooldown always wins
        if stats.cooldown_until and stats.cooldown_until > now:
            stats.health_status = SourceHealthStatus.COOLDOWN.value
            return

        total = stats.total_requests
        if total < _MIN_SAMPLES:
            # Not enough data to make a judgment
            if stats.health_status == SourceHealthStatus.COOLDOWN.value:
                # Was in cooldown but it's cleared — reset to HEALTHY
                stats.health_status = SourceHealthStatus.HEALTHY.value
            return

        bad = stats.failed_requests + stats.blocked_requests + stats.timeout_requests
        bad_rate = bad / total

        current = stats.health_status

        if current == SourceHealthStatus.DEGRADED.value:
            # Recover only if rate drops well below threshold
            if bad_rate < _RECOVER_THRESHOLD:
                stats.health_status = SourceHealthStatus.HEALTHY.value
                logger.info(
                    "health_restored: source=%s domain=%s bad_rate=%.1f%%",
                    stats.source_id, stats.domain or "global", bad_rate * 100,
                )
        elif bad_rate >= _DEGRADE_THRESHOLD:
            stats.health_status = SourceHealthStatus.DEGRADED.value
            logger.warning(
                "health_degraded: source=%s domain=%s bad_rate=%.1f%%",
                stats.source_id, stats.domain or "global", bad_rate * 100,
            )
        else:
            stats.health_status = SourceHealthStatus.HEALTHY.value
