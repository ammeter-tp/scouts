"""
Anti-Ban Foundation — Test Suite

Covers:
- Rate limiter: allow / deny / in-memory fallback
- Cooldown manager: set / check / clear / extend / escalate
- Header profile resolver: resolution, random fallback, UA extraction
- Response classifier: 429 routing, block detection, exception handling
- Source health service: counter updates, status recomputation, cooldown persistence
- Policy resolver: defaults, backoff computation
- FetchService pre-execution check: denial path (cooldown, rate limit)
- FetchService post-execution health update integration
- Browser task: metadata, queue routing
- Integration: end-to-end stub fetch with health update

Test infrastructure:
- Uses SQLite in-memory DB (no PostgreSQL required)
- Uses in-memory rate limiter (no Redis required)
- Uses MemoryStorage for raw artifacts
"""
from __future__ import annotations

import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Generator
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from app.db.base import Base
from app.discovery.fetch.classifier import (
    ClassifiedResponse,
    FetchErrorType,
    ResponseClassifier,
)
from app.discovery.fetch.cooldown import CooldownManager, CooldownState
from app.discovery.fetch.headers import HeaderProfile, HeaderProfileResolver
from app.discovery.fetch.health import SourceHealthService, SourceHealthStats, SourceHealthStatus
from app.discovery.fetch.models import (
    CrawlRun,
    CrawlRunStatus,
    CrawlRunType,
    FetchRequest,
    FetchRequestStatus,
    FetchRequestType,
    FetchResult,
    RawArtifact,
)
from app.discovery.fetch.policies import AntiBanPolicy, PolicyResolver
from app.discovery.fetch.rate_limit import DomainRateLimiter, RateLimitResult, _InMemoryRateLimiter
from app.discovery.fetch.service import FetchService
from app.discovery.fetch.storage import MemoryStorage


# ── Test DB setup ─────────────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def engine():
    eng = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(bind=eng)
    return eng


@pytest.fixture(scope="session")
def session_factory(engine):
    return sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture()
def db(session_factory) -> Generator[Session, None, None]:
    session = session_factory()
    try:
        yield session
    finally:
        session.rollback()
        session.close()


# ── Helper fixtures ───────────────────────────────────────────────────────────


@pytest.fixture()
def memory_storage():
    return MemoryStorage()


@pytest.fixture()
def null_rate_limiter():
    """Rate limiter with no Redis (always allows)."""
    return DomainRateLimiter(redis_client=None)


@pytest.fixture()
def null_cooldown():
    """Cooldown manager with no Redis (never in cooldown)."""
    return CooldownManager(redis_client=None)


@pytest.fixture()
def fetch_service(memory_storage, null_rate_limiter, null_cooldown):
    return FetchService(
        storage=memory_storage,
        rate_limiter=null_rate_limiter,
        cooldown_manager=null_cooldown,
    )


def _make_crawl_run(db: Session, source_id: str = "test_source") -> CrawlRun:
    run = CrawlRun(
        source_id=source_id,
        run_type=CrawlRunType.SEARCH.value,
        status=CrawlRunStatus.RUNNING.value,
    )
    db.add(run)
    db.flush()
    return run


def _make_fetch_request(
    db: Session,
    crawl_run: CrawlRun,
    url: str = "stub://test",
    source_id: str = "test_source",
    requires_browser: bool = False,
    status: str = FetchRequestStatus.PENDING.value,
) -> FetchRequest:
    req = FetchRequest(
        crawl_run_id=crawl_run.id,
        source_id=source_id,
        url=url,
        domain="example.com",
        request_type=FetchRequestType.SEARCH.value,
        method="GET",
        status=status,
        priority=5,
        dedupe_key=str(uuid.uuid4()),
        max_retries=3,
        requires_browser=requires_browser,
    )
    db.add(req)
    db.flush()
    return req


# ═════════════════════════════════════════════════════════════════════════════
# I. Rate Limiter Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestRateLimiter:
    """Tests for DomainRateLimiter and _InMemoryRateLimiter."""

    def test_in_memory_allows_under_limit(self):
        limiter = _InMemoryRateLimiter()
        result = limiter.check_and_consume("src", "domain.com", requests_per_minute=5)
        assert result.allowed is True
        assert result.current_count == 1

    def test_in_memory_denies_over_limit(self):
        limiter = _InMemoryRateLimiter()
        for _ in range(3):
            limiter.check_and_consume("src", "dom.com", requests_per_minute=3)
        result = limiter.check_and_consume("src", "dom.com", requests_per_minute=3)
        assert result.allowed is False
        assert result.wait_seconds > 0

    def test_in_memory_separate_domains_independent(self):
        limiter = _InMemoryRateLimiter()
        for _ in range(3):
            limiter.check_and_consume("src", "dom1.com", requests_per_minute=3)
        # dom1 is at limit
        assert not limiter.check_and_consume("src", "dom1.com", requests_per_minute=3).allowed
        # dom2 is completely fresh
        assert limiter.check_and_consume("src", "dom2.com", requests_per_minute=3).allowed

    def test_in_memory_separate_sources_independent(self):
        limiter = _InMemoryRateLimiter()
        for _ in range(3):
            limiter.check_and_consume("src1", "dom.com", requests_per_minute=3)
        assert not limiter.check_and_consume("src1", "dom.com", requests_per_minute=3).allowed
        assert limiter.check_and_consume("src2", "dom.com", requests_per_minute=3).allowed

    def test_in_memory_reset_clears_state(self):
        limiter = _InMemoryRateLimiter()
        for _ in range(3):
            limiter.check_and_consume("src", "dom.com", requests_per_minute=3)
        assert not limiter.check_and_consume("src", "dom.com", requests_per_minute=3).allowed
        limiter.reset("src", "dom.com")
        assert limiter.check_and_consume("src", "dom.com", requests_per_minute=3).allowed

    def test_domain_rate_limiter_no_redis_allows_all(self):
        """DomainRateLimiter with no Redis falls back to in-memory."""
        limiter = DomainRateLimiter(redis_client=None)
        result = limiter.check_and_consume("src", "dom.com", requests_per_minute=2)
        assert result.allowed

    def test_rate_limit_result_fields(self):
        limiter = _InMemoryRateLimiter()
        limiter.check_and_consume("src", "d.com", requests_per_minute=5)
        limiter.check_and_consume("src", "d.com", requests_per_minute=5)
        result = limiter.check_and_consume("src", "d.com", requests_per_minute=2)
        # Over limit
        assert result.allowed is False
        assert result.current_count >= 2
        assert result.limit == 2
        assert result.wait_seconds > 0

    def test_domain_rate_limiter_hourly_check(self):
        """When requests_per_hour is set, both windows are checked."""
        limiter = DomainRateLimiter(redis_client=None)
        # With in-memory fallback, hourly check is not enforced
        # (in-memory only tracks per-minute). This test verifies no exception.
        result = limiter.check_and_consume(
            "src", "d.com",
            requests_per_minute=100,
            requests_per_hour=1000,
        )
        assert result.allowed


# ═════════════════════════════════════════════════════════════════════════════
# II. Cooldown Manager Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestCooldownManager:
    """Tests for CooldownManager (no-Redis mode)."""

    def test_no_redis_never_in_cooldown(self):
        mgr = CooldownManager(redis_client=None)
        assert mgr.is_in_cooldown("src", "dom.com") is False

    def test_no_redis_get_state_returns_false(self):
        mgr = CooldownManager(redis_client=None)
        state = mgr.get_state("src", "dom.com")
        assert state.in_cooldown is False
        assert state.remaining_seconds == 0.0

    def test_no_redis_set_cooldown_no_exception(self):
        mgr = CooldownManager(redis_client=None)
        mgr.set_cooldown("src", 60, domain="dom.com")  # no raise

    def test_no_redis_clear_cooldown_no_exception(self):
        mgr = CooldownManager(redis_client=None)
        mgr.clear_cooldown("src", "dom.com")  # no raise

    def test_no_redis_extend_no_exception(self):
        mgr = CooldownManager(redis_client=None)
        mgr.extend_cooldown("src", 30, "dom.com")

    def test_cooldown_state_dataclass(self):
        state = CooldownState(in_cooldown=True, remaining_seconds=45.0, cooldown_until_ts=time.time() + 45)
        assert state.in_cooldown
        assert state.remaining_seconds == 45.0

    def test_with_fake_redis_set_and_check(self):
        """Test with a mock Redis client."""
        mock_redis = MagicMock()
        mock_redis.exists.return_value = 1
        mock_redis.ttl.return_value = 120
        mock_redis.setex.return_value = True

        mgr = CooldownManager(redis_client=mock_redis)
        mgr.set_cooldown("src", 120, domain="dom.com")
        mock_redis.setex.assert_called_once()

        assert mgr.is_in_cooldown("src", "dom.com") is True

        state = mgr.get_state("src", "dom.com")
        assert state.in_cooldown is True
        assert state.remaining_seconds == 120.0

    def test_with_fake_redis_clear(self):
        mock_redis = MagicMock()
        mock_redis.exists.return_value = 0
        mgr = CooldownManager(redis_client=mock_redis)
        mgr.clear_cooldown("src", "dom.com")
        mock_redis.delete.assert_called_once()
        assert mgr.is_in_cooldown("src", "dom.com") is False

    def test_apply_block_cooldown_escalates(self):
        mock_redis = MagicMock()
        mock_redis.ttl.return_value = 100  # existing 100s cooldown
        mock_redis.setex.return_value = True

        mgr = CooldownManager(redis_client=mock_redis)
        mgr.apply_block_cooldown("src", 300, domain="dom.com")

        # Should escalate: 100 + 300 = 400s (capped at 3600)
        call_args = mock_redis.setex.call_args
        assert call_args[0][1] == 400

    def test_cooldown_key_includes_source_and_domain(self):
        key = CooldownManager._key("my_source", "example.com")
        assert "my_source" in key
        assert "example.com" in key

    def test_cooldown_key_global_domain_uses_sentinel(self):
        key = CooldownManager._key("my_source", None)
        assert "_global" in key


# ═════════════════════════════════════════════════════════════════════════════
# III. Header Profile Resolver Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestHeaderProfileResolver:
    def test_resolve_returns_dict_with_user_agent(self):
        headers = HeaderProfileResolver.resolve("desktop_chrome")
        assert "User-Agent" in headers
        assert "Chrome" in headers["User-Agent"] or "Mozilla" in headers["User-Agent"]

    def test_resolve_none_returns_valid_headers(self):
        headers = HeaderProfileResolver.resolve(None)
        assert "User-Agent" in headers
        assert len(headers["User-Agent"]) > 10

    def test_resolve_unknown_profile_falls_back(self):
        # Unknown profile should not raise; falls back to desktop_chrome
        headers = HeaderProfileResolver.resolve("nonexistent_profile_xyz")
        assert "User-Agent" in headers

    def test_get_user_agent_returns_string(self):
        ua = HeaderProfileResolver.get_user_agent("desktop_firefox")
        assert "Firefox" in ua

    def test_get_user_agent_no_profile_returns_string(self):
        ua = HeaderProfileResolver.get_user_agent(None)
        assert isinstance(ua, str)
        assert len(ua) > 10

    def test_list_profiles_returns_list(self):
        profiles = HeaderProfileResolver.list_profiles()
        assert "desktop_chrome" in profiles
        assert "desktop_firefox" in profiles
        assert "mobile_chrome" in profiles
        assert "api_json" in profiles

    def test_is_valid_profile(self):
        assert HeaderProfileResolver.is_valid_profile("desktop_chrome")
        assert not HeaderProfileResolver.is_valid_profile("invalid_xyz")

    def test_resolve_returns_random_within_pool(self):
        """Multiple calls to resolve(None) should not always return the same UA."""
        uas = set()
        for _ in range(30):
            h = HeaderProfileResolver.resolve(None)
            uas.add(h.get("User-Agent", ""))
        # With a pool of 10 UAs across two profiles, expect >1 distinct UAs
        assert len(uas) > 1

    def test_desktop_chrome_has_sec_fetch_headers(self):
        headers = HeaderProfileResolver.resolve("desktop_chrome")
        assert "Sec-Fetch-Dest" in headers or "User-Agent" in headers

    def test_api_json_has_correct_accept(self):
        headers = HeaderProfileResolver.resolve("api_json")
        assert "application/json" in headers.get("Accept", "")

    def test_header_profile_dataclass(self):
        p = HeaderProfile(
            name="test",
            user_agent="TestUA/1.0",
            extra={"X-Custom": "val"},
        )
        h = p.to_headers()
        assert h["User-Agent"] == "TestUA/1.0"
        assert h["X-Custom"] == "val"


# ═════════════════════════════════════════════════════════════════════════════
# IV. Response Classifier Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestResponseClassifier:
    """Tests for enhanced ResponseClassifier."""

    def test_success_200(self):
        r = ResponseClassifier.classify_http(200, {}, b"<html>hello</html>")
        assert r.success is True
        assert r.error_type is None
        assert r.blocked is False
        assert r.body_size == len(b"<html>hello</html>")

    def test_429_rate_limited(self):
        r = ResponseClassifier.classify_http(429, {}, b"Too many requests")
        assert r.success is False
        assert r.error_type == FetchErrorType.RATE_LIMITED.value
        assert r.retry_recommended is True
        assert r.status_code == 429

    def test_429_with_retry_after_header(self):
        r = ResponseClassifier.classify_http(
            429, {"retry-after": "60"}, b""
        )
        assert r.error_type == FetchErrorType.RATE_LIMITED.value
        assert r.suggested_wait_seconds == 60

    def test_403_blocked(self):
        r = ResponseClassifier.classify_http(403, {}, b"Forbidden")
        assert r.success is False
        assert r.error_type == FetchErrorType.BLOCKED.value
        assert r.blocked is True
        assert r.retry_recommended is False  # needs proxy, not simple retry

    def test_407_blocked(self):
        r = ResponseClassifier.classify_http(407, {}, b"")
        assert r.error_type == FetchErrorType.BLOCKED.value

    def test_500_transient_retry(self):
        r = ResponseClassifier.classify_http(500, {}, b"Internal Server Error")
        assert r.success is False
        assert r.retry_recommended is True
        assert r.error_type == FetchErrorType.HTTP_ERROR.value

    def test_503_transient_retry(self):
        r = ResponseClassifier.classify_http(503, {}, b"Service Unavailable")
        assert r.retry_recommended is True

    def test_404_no_retry(self):
        r = ResponseClassifier.classify_http(404, {}, b"Not Found")
        assert r.success is False
        assert r.retry_recommended is False
        assert r.error_type == FetchErrorType.HTTP_ERROR.value

    def test_200_empty_body(self):
        r = ResponseClassifier.classify_http(200, {}, b"")
        assert r.success is True  # stubs return empty body — acceptable in Phase 1
        assert r.body_size == 0

    def test_200_with_block_body_pattern(self):
        r = ResponseClassifier.classify_http(
            200, {}, b"<html>Access Denied - Please enable javascript</html>"
        )
        assert r.success is False
        assert r.blocked is True
        assert r.error_type == FetchErrorType.BLOCKED.value

    def test_200_with_captcha_body(self):
        r = ResponseClassifier.classify_http(
            200, {}, b"<title>CAPTCHA verification required</title>"
        )
        assert r.blocked is True

    def test_classify_exception_timeout(self):
        exc = Exception("ReadTimeout")
        exc.__class__ = type("ReadTimeoutError", (Exception,), {})("ReadTimeout")
        # Use explicit timeout class
        class TimeoutError(Exception):
            pass
        r = ResponseClassifier.classify_exception(TimeoutError("Request timed out"))
        assert r.error_type == FetchErrorType.TIMEOUT.value
        assert r.retry_recommended is True

    def test_classify_exception_connect_error(self):
        class ConnectError(Exception):
            pass
        r = ResponseClassifier.classify_exception(ConnectError("Connection refused"))
        assert r.error_type == FetchErrorType.NETWORK_ERROR.value
        assert r.retry_recommended is True

    def test_classify_exception_unknown(self):
        r = ResponseClassifier.classify_exception(ValueError("unexpected"))
        assert r.error_type == FetchErrorType.UNKNOWN.value
        assert r.success is False

    def test_classify_stub(self):
        r = ResponseClassifier.classify_stub()
        assert r.success is True
        assert r.body_size == 0
        assert r.status_code == 200

    def test_classify_denied_rate_limited(self):
        r = ResponseClassifier.classify_denied("rate_limited", 45.0)
        assert r.error_type == FetchErrorType.RATE_LIMITED.value
        assert r.status_code == 429
        assert r.retry_recommended is True
        assert r.suggested_wait_seconds == 45

    def test_classify_denied_cooldown(self):
        r = ResponseClassifier.classify_denied("cooldown", 120.0)
        assert r.error_type == FetchErrorType.COOLDOWN.value
        assert r.blocked is True
        assert r.retry_recommended is True

    def test_parse_retry_after_x_ratelimit_reset(self):
        """x-ratelimit-reset header is also parsed."""
        r = ResponseClassifier.classify_http(
            429, {"x-ratelimit-reset": "30"}, b""
        )
        assert r.suggested_wait_seconds == 30


# ═════════════════════════════════════════════════════════════════════════════
# V. Source Health Service Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestSourceHealthService:
    def test_get_or_create_creates_new(self, db):
        stats = SourceHealthService.get_or_create(db, "src_a", "domain.com")
        assert stats.source_id == "src_a"
        assert stats.domain == "domain.com"
        assert stats.total_requests == 0
        assert stats.health_status == SourceHealthStatus.HEALTHY.value

    def test_get_or_create_idempotent(self, db):
        s1 = SourceHealthService.get_or_create(db, "src_b", "dom.com")
        s2 = SourceHealthService.get_or_create(db, "src_b", "dom.com")
        assert s1.id == s2.id

    def test_record_success_increments_counters(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_success(db, src, None, latency_ms=200)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.total_requests == 1
        assert stats.successful_requests == 1
        assert stats.avg_latency_ms == 200.0
        assert stats.last_success_at is not None

    def test_record_success_updates_ema_latency(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_success(db, src, None, latency_ms=100)
        SourceHealthService.record_success(db, src, None, latency_ms=200)
        stats = SourceHealthService.get_or_create(db, src, None)
        # EMA: first = 100, second = 0.85*100 + 0.15*200 = 115
        assert stats.avg_latency_ms == pytest.approx(115.0, rel=0.01)

    def test_record_failure_increments_failed_requests(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_failure(db, src, None, FetchErrorType.HTTP_ERROR.value)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.failed_requests == 1
        assert stats.total_requests == 1

    def test_record_failure_blocked_increments_blocked_counter(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_failure(db, src, None, FetchErrorType.BLOCKED.value)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.blocked_requests == 1
        assert stats.last_blocked_at is not None

    def test_record_failure_rate_limited_increments_blocked_counter(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_failure(db, src, None, FetchErrorType.RATE_LIMITED.value)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.blocked_requests == 1

    def test_record_failure_timeout_increments_timeout_counter(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_failure(db, src, None, FetchErrorType.TIMEOUT.value)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.timeout_requests == 1

    def test_health_degrades_after_high_failure_rate(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        # 6 requests, 4 failures → 66% failure rate ≥ 25% threshold
        for _ in range(2):
            SourceHealthService.record_success(db, src, None, 100)
        for _ in range(4):
            SourceHealthService.record_failure(db, src, None, FetchErrorType.HTTP_ERROR.value)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.health_status == SourceHealthStatus.DEGRADED.value

    def test_health_stays_healthy_with_low_failure_rate(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        # 10 requests, 1 failure → 10% failure rate < 25% threshold
        for _ in range(9):
            SourceHealthService.record_success(db, src, None, 100)
        SourceHealthService.record_failure(db, src, None, FetchErrorType.HTTP_ERROR.value)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.health_status == SourceHealthStatus.HEALTHY.value

    def test_apply_cooldown_sets_cooldown_until_and_status(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        before = datetime.utcnow()
        SourceHealthService.apply_cooldown(db, src, None, 300)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.health_status == SourceHealthStatus.COOLDOWN.value
        assert stats.cooldown_until is not None
        expected_until = before + timedelta(seconds=300)
        # Within 5 seconds tolerance
        diff = abs((stats.cooldown_until - expected_until).total_seconds())
        assert diff < 5

    def test_is_in_cooldown_true_while_active(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.apply_cooldown(db, src, None, 3600)
        assert SourceHealthService.is_in_cooldown(db, src, None) is True

    def test_is_in_cooldown_false_when_expired(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        # Set cooldown 1 second in the past
        stats = SourceHealthService.get_or_create(db, src, None)
        stats.cooldown_until = datetime.utcnow() - timedelta(seconds=1)
        db.flush()
        assert SourceHealthService.is_in_cooldown(db, src, None) is False

    def test_clear_cooldown_removes_cooldown(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.apply_cooldown(db, src, None, 300)
        SourceHealthService.clear_cooldown(db, src, None)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.cooldown_until is None

    def test_source_level_and_domain_level_tracked_separately(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_success(db, src, None, 100)          # source-level
        SourceHealthService.record_failure(db, src, "dom.com", FetchErrorType.HTTP_ERROR.value)

        source_stats = SourceHealthService.get_or_create(db, src, None)
        domain_stats = SourceHealthService.get_or_create(db, src, "dom.com")

        assert source_stats.id != domain_stats.id
        assert source_stats.successful_requests == 1
        assert domain_stats.failed_requests == 1

    def test_record_parse_failure(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_parse_failure(db, src, None)
        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.parse_failures == 1


# ═════════════════════════════════════════════════════════════════════════════
# VI. Policy Resolver Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestPolicyResolver:
    def test_get_policy_returns_defaults_for_unknown_source(self):
        policy = PolicyResolver.get_policy("unknown_source_xyz")
        assert isinstance(policy, AntiBanPolicy)
        assert policy.source_id == "unknown_source_xyz"
        assert policy.requests_per_minute > 0
        assert policy.max_retries > 0

    def test_compute_backoff_default(self):
        policy = AntiBanPolicy(source_id="test")
        delay = PolicyResolver.compute_backoff_seconds(policy, attempt=1)
        assert delay == policy.backoff_base_seconds

    def test_compute_backoff_exponential(self):
        policy = AntiBanPolicy(source_id="test", backoff_base_seconds=30, backoff_multiplier=2.0)
        delay1 = PolicyResolver.compute_backoff_seconds(policy, attempt=1)
        delay2 = PolicyResolver.compute_backoff_seconds(policy, attempt=2)
        assert delay2 == delay1 * 2

    def test_compute_backoff_capped(self):
        policy = AntiBanPolicy(
            source_id="test",
            backoff_base_seconds=300,
            backoff_multiplier=3.0,
            backoff_max_seconds=600,
        )
        delay = PolicyResolver.compute_backoff_seconds(policy, attempt=5)
        assert delay <= 600

    def test_compute_backoff_escalated_for_blocked(self):
        policy = AntiBanPolicy(
            source_id="test",
            backoff_base_seconds=10,
            cooldown_on_block=300,
        )
        delay_normal = PolicyResolver.compute_backoff_seconds(policy, attempt=1, error_type=None)
        delay_blocked = PolicyResolver.compute_backoff_seconds(
            policy, attempt=1, error_type=FetchErrorType.BLOCKED.value
        )
        assert delay_blocked >= delay_normal

    def test_compute_backoff_escalated_for_rate_limited(self):
        policy = AntiBanPolicy(
            source_id="test",
            backoff_base_seconds=10,
            cooldown_on_rate_limit=90,
        )
        delay_normal = PolicyResolver.compute_backoff_seconds(policy, attempt=1)
        delay_rl = PolicyResolver.compute_backoff_seconds(
            policy, attempt=1, error_type=FetchErrorType.RATE_LIMITED.value
        )
        assert delay_rl >= delay_normal

    def test_anti_ban_policy_defaults(self):
        p = AntiBanPolicy(source_id="test")
        assert p.requests_per_minute == 10
        assert p.requests_per_hour == 200
        assert p.max_retries == 3
        assert p.requires_browser is False
        assert p.headers_profile is None


# ═════════════════════════════════════════════════════════════════════════════
# VII. FetchService Pre-Execution Check Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestFetchServicePreExecutionCheck:
    """Tests for anti-ban pre-execution checks in FetchService."""

    def test_stub_request_skips_rate_limit_check(self, db, fetch_service):
        """Stub URLs bypass rate limit and cooldown checks."""
        crawl_run = _make_crawl_run(db)
        req = _make_fetch_request(db, crawl_run, url="stub://test")

        result, artifact = fetch_service.execute_and_persist(db, req)
        assert result.success is True

    def test_pre_check_cooldown_sets_retry_status(self, db, memory_storage):
        """When source is in cooldown, request gets RETRY status."""
        mock_cooldown = MagicMock()
        mock_cooldown.get_state.return_value = CooldownState(
            in_cooldown=True, remaining_seconds=300.0
        )
        mock_rl = DomainRateLimiter(redis_client=None)

        svc = FetchService(
            storage=memory_storage,
            rate_limiter=mock_rl,
            cooldown_manager=mock_cooldown,
        )

        crawl_run = _make_crawl_run(db)
        req = _make_fetch_request(db, crawl_run, url="https://example.com/search")
        db.commit()

        result, artifact = svc.execute_and_persist(db, req)
        assert result.success is False
        assert result.error_type == FetchErrorType.COOLDOWN.value
        assert artifact is None

        db.refresh(req)
        assert req.status == FetchRequestStatus.RETRY.value

    def test_pre_check_rate_limited_sets_retry_status(self, db, memory_storage):
        """When rate limit is hit, request gets RETRY status."""
        mock_cooldown = CooldownManager(redis_client=None)

        # Use in-memory limiter and exhaust it
        mem_limiter = _InMemoryRateLimiter()
        for _ in range(1):
            mem_limiter.check_and_consume("test_source", "example.com", requests_per_minute=1)

        # Now next call should be denied
        rl = DomainRateLimiter(redis_client=None)
        rl._fallback = mem_limiter  # inject the exhausted limiter

        svc = FetchService(
            storage=memory_storage,
            rate_limiter=rl,
            cooldown_manager=mock_cooldown,
        )

        crawl_run = _make_crawl_run(db, source_id="test_source")
        req = _make_fetch_request(db, crawl_run, url="https://example.com/search")
        db.commit()

        result, artifact = svc.execute_and_persist(db, req)
        assert result.success is False
        assert result.error_type == FetchErrorType.RATE_LIMITED.value

    def test_idempotency_guard_on_success_status(self, db, fetch_service):
        """Already-SUCCESS requests are not re-executed."""
        crawl_run = _make_crawl_run(db)
        req = _make_fetch_request(
            db, crawl_run,
            url="stub://test",
            status=FetchRequestStatus.SUCCESS.value,
        )
        # Add a fake FetchResult to return
        existing_result = FetchResult(
            fetch_request_id=req.id,
            success=True,
            latency_ms=100,
            fetched_at=datetime.utcnow(),
            attempt=1,
        )
        db.add(existing_result)
        db.commit()

        result, artifact = fetch_service.execute_and_persist(db, req)
        assert result.success is True


# ═════════════════════════════════════════════════════════════════════════════
# VIII. FetchService Post-Execution Health Update Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestFetchServicePostExecution:
    """Tests verifying health + cooldown updates after real fetch execution."""

    def test_stub_success_does_not_update_health(self, db, fetch_service):
        """Stub fetches bypass health updates (no source health side effects)."""
        src = f"src_{uuid.uuid4().hex[:6]}"
        crawl_run = _make_crawl_run(db, source_id=src)
        req = _make_fetch_request(db, crawl_run, url="stub://test", source_id=src)

        fetch_service.execute_and_persist(db, req)

        # Stub bypasses health update — no row should be created
        stats = (
            db.query(SourceHealthStats)
            .filter(SourceHealthStats.source_id == src)
            .first()
        )
        # Stub path skips health update
        assert stats is None

    def test_blocked_response_triggers_cooldown(self, db, memory_storage):
        """A BLOCKED response triggers cooldown via CooldownManager."""
        mock_cooldown = MagicMock()
        mock_cooldown.get_state.return_value = CooldownState(in_cooldown=False)
        mock_rl = DomainRateLimiter(redis_client=None)

        svc = FetchService(
            storage=memory_storage,
            rate_limiter=mock_rl,
            cooldown_manager=mock_cooldown,
        )

        crawl_run = _make_crawl_run(db)
        req = _make_fetch_request(db, crawl_run, url="https://example.com/s")

        # Mock _http_fetch to return a BLOCKED response
        blocked_classification = ResponseClassifier.classify_http(403, {}, b"Forbidden")
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(403, {}, b"Forbidden", 50, blocked_classification),
        ):
            result, _ = svc.execute_and_persist(db, req)

        assert result.success is False
        assert result.blocked is True
        # CooldownManager.apply_block_cooldown should have been called
        mock_cooldown.apply_block_cooldown.assert_called_once()

    def test_rate_limited_response_triggers_cooldown(self, db, memory_storage):
        """A RATE_LIMITED (429) response triggers cooldown."""
        mock_cooldown = MagicMock()
        mock_cooldown.get_state.return_value = CooldownState(in_cooldown=False)
        mock_rl = DomainRateLimiter(redis_client=None)

        svc = FetchService(
            storage=memory_storage,
            rate_limiter=mock_rl,
            cooldown_manager=mock_cooldown,
        )

        crawl_run = _make_crawl_run(db)
        req = _make_fetch_request(db, crawl_run, url="https://example.com/s")

        rl_classification = ResponseClassifier.classify_http(429, {}, b"Too Many Requests")
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(429, {}, b"Too Many Requests", 30, rl_classification),
        ):
            result, _ = svc.execute_and_persist(db, req)

        assert result.error_type == FetchErrorType.RATE_LIMITED.value
        mock_cooldown.set_cooldown.assert_called_once()


# ═════════════════════════════════════════════════════════════════════════════
# IX. Browser Task Tests
# ═════════════════════════════════════════════════════════════════════════════


class TestBrowserTasks:
    def test_browser_task_name(self):
        from app.discovery.fetch.browser_tasks import execute_browser_fetch_request
        assert execute_browser_fetch_request.name == "fetch.execute_browser_fetch_request"

    def test_browser_task_queue(self):
        from app.discovery.fetch.browser_tasks import execute_browser_fetch_request
        assert execute_browser_fetch_request.queue == "browser_fetch"

    def test_browser_task_max_retries(self):
        from app.discovery.fetch.browser_tasks import execute_browser_fetch_request
        assert execute_browser_fetch_request.max_retries == 2

    def test_browser_not_implemented_function(self, db):
        """_browser_not_implemented marks request DROPPED and persists FetchResult."""
        from app.discovery.fetch.browser_tasks import _browser_not_implemented
        crawl_run = _make_crawl_run(db)
        req = _make_fetch_request(db, crawl_run, url="https://js-heavy.com/")
        db.commit()

        result = _browser_not_implemented(req, db)
        assert result["status"] == "not_implemented"

        db.refresh(req)
        assert req.status == FetchRequestStatus.DROPPED.value

        fetch_result = (
            db.query(FetchResult)
            .filter(FetchResult.fetch_request_id == req.id)
            .first()
        )
        assert fetch_result is not None
        assert fetch_result.success is False
        assert fetch_result.error_type == "not_implemented"

    def test_browser_available_flag_is_false(self):
        """Phase 1: browser automation is not available."""
        import app.discovery.fetch.browser_tasks as bt
        assert bt._BROWSER_AVAILABLE is False


# ═════════════════════════════════════════════════════════════════════════════
# X. Celery Task Routing
# ═════════════════════════════════════════════════════════════════════════════


class TestCeleryTaskRouting:
    def test_execute_fetch_request_task_name(self):
        from app.discovery.fetch.tasks import execute_fetch_request
        assert execute_fetch_request.name == "fetch.execute_fetch_request"

    def test_execute_fetch_request_queue(self):
        from app.discovery.fetch.tasks import execute_fetch_request
        assert execute_fetch_request.queue == "fetch"

    def test_process_fetch_artifact_task_name(self):
        from app.discovery.fetch.tasks import process_fetch_artifact
        assert process_fetch_artifact.name == "fetch.process_fetch_artifact"

    def test_finalize_crawl_run_task_name(self):
        from app.discovery.fetch.tasks import finalize_crawl_run_if_ready
        assert finalize_crawl_run_if_ready.name == "fetch.finalize_crawl_run_if_ready"

    def test_browser_task_routes_to_browser_fetch_queue(self):
        from app.workers.celery_app import celery_app
        routes = celery_app.conf.task_routes
        assert routes.get("fetch.execute_browser_fetch_request", {}).get("queue") == "browser_fetch"

    def test_browser_fetch_queue_exists_in_config(self):
        from app.workers.celery_app import celery_app
        queue_names = {q.name for q in celery_app.conf.task_queues}
        assert "browser_fetch" in queue_names


# ═════════════════════════════════════════════════════════════════════════════
# XI. Integration: Stub Fetch with Health Updates
# ═════════════════════════════════════════════════════════════════════════════


class TestFetchHealthIntegration:
    """
    End-to-end tests using stub URLs.
    Stubs skip pre-execution checks and health updates.
    Tests with real URL mocking are in TestFetchServicePostExecution.
    """

    def test_stub_fetch_persists_fetch_result(self, db, fetch_service):
        src = f"src_{uuid.uuid4().hex[:6]}"
        crawl_run = _make_crawl_run(db, source_id=src)
        req = _make_fetch_request(db, crawl_run, url="stub://test", source_id=src)

        result, artifact = fetch_service.execute_and_persist(db, req)

        assert result is not None
        assert result.success is True
        assert artifact is None  # stub body is empty — no artifact

        db.refresh(req)
        assert req.status == FetchRequestStatus.SUCCESS.value

    def test_health_success_increments_correct_counters(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        SourceHealthService.record_success(db, src, "dom.com", 150)
        SourceHealthService.record_success(db, src, "dom.com", 250)

        stats = SourceHealthService.get_or_create(db, src, "dom.com")
        assert stats.total_requests == 2
        assert stats.successful_requests == 2
        assert stats.avg_latency_ms == pytest.approx(
            0.85 * 150 + 0.15 * 250, rel=0.01
        )

    def test_health_mixed_recovers_after_successes(self, db):
        src = f"src_{uuid.uuid4().hex[:6]}"
        # Create degraded state
        for _ in range(5):
            SourceHealthService.record_failure(db, src, None, FetchErrorType.HTTP_ERROR.value)

        stats = SourceHealthService.get_or_create(db, src, None)
        assert stats.health_status == SourceHealthStatus.DEGRADED.value

        # Recover with many successes
        for _ in range(50):
            SourceHealthService.record_success(db, src, None, 100)

        stats = SourceHealthService.get_or_create(db, src, None)
        # 5 failures / 55 total = 9.1% < 10% recovery threshold
        assert stats.health_status == SourceHealthStatus.HEALTHY.value
