"""
Discovery subsystem tests.

Coverage:
- Job creation (API + service)
- Source fan-out (orchestrator dispatch)
- State machine transitions
- Partial result visibility while job running
- Job status progression: PENDING → RUNNING → COMPLETED/PARTIAL/FAILED
- Source failure isolation: one failure does not kill the job
- Job finalization (all sources done)
- Idempotent operations: finalize_job_if_ready, refresh_job_progress, mark_source_completed
- Retry policy application
- Result pagination
- Job cancellation

Test strategy:
- Unit-level: test orchestrator methods directly with real SQLite DB
- Integration-level: test API endpoints with mocked Celery
- Celery is always mocked — no real workers run

SQLite notes:
- postgresql.JSONB falls back to TEXT (JSON serialized strings)
- postgresql.UUID falls back to CHAR/VARCHAR (string representation)
- All tests remain DB-agnostic at the query level
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Generator
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

# ── Bootstrap env before any app import ──────────────────────────────────────
import os

os.environ.setdefault("DATABASE_URL", "sqlite:///./test_discovery.db")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("SECRET_KEY", "discovery-test-secret")
os.environ.setdefault("OLLAMA_URL", "http://localhost:11434")

# ─────────────────────────────────────────────────────────────────────────────


TEST_DB_URL = "sqlite:///./test_discovery.db"

engine = create_engine(TEST_DB_URL, connect_args={"check_same_thread": False})
TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture(scope="session", autouse=True)
def create_all_tables():
    """Create all tables once per session, drop at teardown."""
    import app.db.all_models  # noqa: F401 — registers all models including discovery
    from app.db.base import Base

    Base.metadata.create_all(bind=engine)
    yield
    Base.metadata.drop_all(bind=engine)
    try:
        os.remove("./test_discovery.db")
    except FileNotFoundError:
        pass


@pytest.fixture()
def db(create_all_tables) -> Generator[Session, None, None]:
    """Function-scoped session. Rolled back after each test for clean state."""
    connection = engine.connect()
    transaction = connection.begin()
    session = Session(bind=connection)
    try:
        yield session
    finally:
        session.close()
        transaction.rollback()
        connection.close()


@pytest.fixture()
def test_user(db: Session):
    """Create a User for testing."""
    from app.models.user import User

    user = User(
        email=f"test_{uuid.uuid4().hex[:8]}@discovery.test",
        hashed_password="hashed_test_pass",
    )
    db.add(user)
    db.flush()
    return user


@pytest.fixture()
def mock_celery():
    """
    Mock all Celery task dispatches.
    Returns a MagicMock result object with a predictable .id.
    """
    mock_result = MagicMock()
    mock_result.id = "mock-celery-task-id-" + uuid.uuid4().hex[:8]

    with patch(
        "app.discovery.services.orchestrator.DiscoveryOrchestrator._dispatch_single_source_task",
        return_value=mock_result.id,
    ) as mock_dispatch, patch(
        "app.discovery.services.orchestrator.DiscoveryOrchestrator._trigger_normalization",
    ), patch(
        "app.discovery.services.orchestrator.DiscoveryOrchestrator._trigger_verification",
    ), patch(
        "app.discovery.services.orchestrator.DiscoveryOrchestrator._trigger_refresh",
    ):
        yield mock_dispatch


@pytest.fixture()
def orchestrator():
    from app.discovery.services.orchestrator import DiscoveryOrchestrator

    return DiscoveryOrchestrator()


@pytest.fixture()
def discovery_service():
    from app.discovery.services.discovery_service import DiscoveryService

    return DiscoveryService()


# ── Helpers ───────────────────────────────────────────────────────────────────


def _make_job(db: Session, user_id: int, sources: list[str] | None = None) -> "DiscoveryJob":
    """Create a DiscoveryJob with given sources (or dataset_stub by default)."""
    from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
    from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus

    source_ids = sources or ["dataset_stub"]
    job = DiscoveryJob(
        user_id=user_id,
        status=DiscoveryJobStatus.PENDING.value,
        search_params={"query": "tech companies", "industry": "Technology"},
        priority=5,
        total_sources=len(source_ids),
        active_sources=0,
        max_total_results=50,
        timeout_seconds=300,
        trace_id=uuid.uuid4().hex,
    )
    db.add(job)
    db.flush()

    for sid in source_ids:
        js = DiscoveryJobSource(
            job_id=job.id,
            source_id=sid,
            status=DiscoveryJobSourceStatus.PENDING.value,
            max_results=20,
            max_pages=3,
            max_retries=3,
        )
        db.add(js)

    db.flush()
    return job


def _make_candidate(
    source_id: str = "dataset_stub",
    source_record_id: str | None = None,
    company_name: str = "Acme Corp",
) -> "DiscoveredCandidate":
    from app.discovery.adapters.base import DiscoveredCandidate

    return DiscoveredCandidate(
        source_id=source_id,
        source_record_id=source_record_id or f"rec-{uuid.uuid4().hex[:8]}",
        company_name=company_name,
        website=f"https://{company_name.lower().replace(' ', '')}.example.com",
        domain=f"{company_name.lower().replace(' ', '')}.example.com",
        confidence_score=0.85,
    )


# ══════════════════════════════════════════════════════════════════════════════
# A. JOB CREATION
# ══════════════════════════════════════════════════════════════════════════════


class TestJobCreation:
    def test_create_job_returns_pending_status(self, db, test_user):
        job = _make_job(db, test_user.id)
        assert job.status == "pending"
        assert job.total_sources == 1
        assert job.completed_sources == 0
        assert job.failed_sources == 0
        assert job.active_sources == 0

    def test_create_job_with_multiple_sources(self, db, test_user):
        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        assert job.total_sources == 2

        from app.discovery.models.job_source import DiscoveryJobSource
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        assert len(sources) == 2
        source_ids = {s.source_id for s in sources}
        assert source_ids == {"dataset_stub", "directory_stub"}

    def test_all_sources_start_as_pending(self, db, test_user):
        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus

        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        for s in sources:
            assert s.status == DiscoveryJobSourceStatus.PENDING.value

    def test_job_has_trace_id(self, db, test_user):
        job = _make_job(db, test_user.id)
        assert job.trace_id is not None
        assert len(job.trace_id) > 0


# ══════════════════════════════════════════════════════════════════════════════
# B. FAN-OUT: DISPATCH SOURCE TASKS
# ══════════════════════════════════════════════════════════════════════════════


class TestFanOut:
    def test_dispatch_source_tasks_queues_all_pending(self, db, test_user, mock_celery):
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        orchestrator = DiscoveryOrchestrator()
        dispatched = orchestrator.dispatch_source_tasks(db, job.id)

        assert dispatched == 2
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        for s in sources:
            assert s.status == DiscoveryJobSourceStatus.QUEUED.value

    def test_dispatch_transitions_job_to_running(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        orchestrator = DiscoveryOrchestrator()
        orchestrator.dispatch_source_tasks(db, job.id)

        db.refresh(job)
        assert job.status == DiscoveryJobStatus.RUNNING.value
        assert job.started_at is not None

    def test_start_job_is_alias_for_dispatch(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        orchestrator = DiscoveryOrchestrator()
        count = orchestrator.start_job(db, job.id)

        db.refresh(job)
        assert count == 1
        assert job.status == DiscoveryJobStatus.RUNNING.value

    def test_dispatch_with_no_sources_finalizes_immediately(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        # Job with total_sources=0 — edge case
        from app.discovery.models.job import DiscoveryJob

        job = DiscoveryJob(
            user_id=test_user.id,
            status=DiscoveryJobStatus.PENDING.value,
            search_params={"query": "x"},
            total_sources=0,
            active_sources=0,
            max_total_results=10,
            timeout_seconds=60,
        )
        db.add(job)
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        with patch.object(orchestrator, "_finalize_job") as mock_finalize:
            orchestrator.dispatch_source_tasks(db, job.id)
            mock_finalize.assert_called_once()

    def test_dispatch_skips_non_pending_job(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        job.status = DiscoveryJobStatus.RUNNING.value
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        count = orchestrator.start_job(db, job.id)
        assert count == 0


# ══════════════════════════════════════════════════════════════════════════════
# C. STATE MACHINE TRANSITIONS
# ══════════════════════════════════════════════════════════════════════════════


class TestStateMachine:
    def test_valid_job_transitions(self):
        from app.discovery.services.state_machine import validate_job_transition

        assert validate_job_transition("pending", "running") is True
        assert validate_job_transition("running", "completed") is True
        assert validate_job_transition("running", "partial") is True
        assert validate_job_transition("running", "failed") is True
        assert validate_job_transition("running", "cancelled") is True
        assert validate_job_transition("stuck", "running") is True

    def test_invalid_job_transition_raises(self):
        from app.discovery.services.state_machine import (
            InvalidTransitionError,
            validate_job_transition,
        )

        with pytest.raises(InvalidTransitionError):
            validate_job_transition("completed", "running", strict=True)
        with pytest.raises(InvalidTransitionError):
            validate_job_transition("failed", "pending", strict=True)
        with pytest.raises(InvalidTransitionError):
            validate_job_transition("pending", "completed", strict=True)

    def test_invalid_job_transition_returns_false_when_not_strict(self):
        from app.discovery.services.state_machine import validate_job_transition

        assert validate_job_transition("completed", "running", strict=False) is False
        assert validate_job_transition("failed", "pending", strict=False) is False

    def test_valid_source_transitions(self):
        from app.discovery.services.state_machine import validate_source_transition

        assert validate_source_transition("pending", "queued") is True
        assert validate_source_transition("queued", "running") is True
        assert validate_source_transition("running", "fetching") is True
        assert validate_source_transition("fetching", "parsing") is True
        assert validate_source_transition("parsing", "normalizing") is True
        assert validate_source_transition("normalizing", "success") is True
        assert validate_source_transition("failed", "queued") is True  # retry path

    def test_terminal_source_statuses(self):
        from app.discovery.services.state_machine import is_source_terminal

        assert is_source_terminal("success") is True
        assert is_source_terminal("failed") is True
        assert is_source_terminal("exhausted") is True
        assert is_source_terminal("parse_error") is True
        assert is_source_terminal("skipped") is True
        assert is_source_terminal("running") is False
        assert is_source_terminal("pending") is False

    def test_active_source_statuses(self):
        from app.discovery.services.state_machine import is_source_active

        assert is_source_active("queued") is True
        assert is_source_active("running") is True
        assert is_source_active("fetching") is True
        assert is_source_active("parsing") is True
        assert is_source_active("normalizing") is True
        assert is_source_active("success") is False
        assert is_source_active("failed") is False


# ══════════════════════════════════════════════════════════════════════════════
# D. MARK SOURCE RUNNING / FETCHING / PARSING
# ══════════════════════════════════════════════════════════════════════════════


class TestSourceStateTransitions:
    def test_mark_source_running_sets_status_and_started_at(self, db, test_user, mock_celery):
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()

        orchestrator = DiscoveryOrchestrator()
        # Manually put into QUEUED first
        js.status = DiscoveryJobSourceStatus.QUEUED.value
        db.flush()

        orchestrator.mark_source_running(db, js.id, celery_task_id="test-task-id")
        db.refresh(js)

        assert js.status == DiscoveryJobSourceStatus.RUNNING.value
        assert js.started_at is not None
        assert js.celery_task_id == "test-task-id"

    def test_mark_source_running_noop_if_terminal(self, db, test_user):
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.SUCCESS.value
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        orchestrator.mark_source_running(db, js.id)
        db.refresh(js)

        assert js.status == DiscoveryJobSourceStatus.SUCCESS.value  # unchanged

    def test_mark_source_fetching_advances_state(self, db, test_user):
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        DiscoveryOrchestrator().mark_source_fetching(db, js.id)
        db.refresh(js)
        assert js.status == DiscoveryJobSourceStatus.FETCHING.value

    def test_mark_source_parsing_advances_state(self, db, test_user):
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.FETCHING.value
        db.flush()

        DiscoveryOrchestrator().mark_source_parsing(db, js.id)
        db.refresh(js)
        assert js.status == DiscoveryJobSourceStatus.PARSING.value


# ══════════════════════════════════════════════════════════════════════════════
# E. MARK SOURCE COMPLETED (FAN-IN)
# ══════════════════════════════════════════════════════════════════════════════


class TestMarkSourceCompleted:
    def test_persists_candidates_as_results(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJob
        from app.discovery.models.job_result import DiscoveryJobResult
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        candidates = [
            _make_candidate("dataset_stub", company_name=f"Company {i}")
            for i in range(3)
        ]

        DiscoveryOrchestrator().mark_source_completed(db, js.id, candidates)

        results = db.query(DiscoveryJobResult).filter(
            DiscoveryJobResult.job_source_id == js.id
        ).all()
        assert len(results) == 3

        db.refresh(js)
        assert js.status == DiscoveryJobSourceStatus.SUCCESS.value
        assert js.raw_result_count == 3

    def test_updates_job_result_count(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJob
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        candidates = [_make_candidate() for _ in range(5)]
        DiscoveryOrchestrator().mark_source_completed(db, js.id, candidates)

        db.refresh(job)
        assert job.result_count == 5
        assert job.completed_sources == 1

    def test_budget_cap_limits_results(self, db, test_user, mock_celery):
        from app.discovery.models.job_result import DiscoveryJobResult
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        job.max_total_results = 2  # cap at 2
        job.result_count = 0
        db.flush()

        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        candidates = [_make_candidate() for _ in range(10)]  # 10 > budget of 2
        DiscoveryOrchestrator().mark_source_completed(db, js.id, candidates)

        results = db.query(DiscoveryJobResult).filter(
            DiscoveryJobResult.job_source_id == js.id
        ).all()
        assert len(results) == 2  # capped at budget

    def test_idempotent_second_call_is_noop(self, db, test_user, mock_celery):
        from app.discovery.models.job_result import DiscoveryJobResult
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        candidates = [_make_candidate()]
        orchestrator = DiscoveryOrchestrator()
        orchestrator.mark_source_completed(db, js.id, candidates)

        count_after_first = db.query(DiscoveryJobResult).filter(
            DiscoveryJobResult.job_source_id == js.id
        ).count()

        # Second call — source is now SUCCESS (terminal)
        orchestrator.mark_source_completed(db, js.id, candidates)

        count_after_second = db.query(DiscoveryJobResult).filter(
            DiscoveryJobResult.job_source_id == js.id
        ).count()

        assert count_after_first == count_after_second  # no duplicates

    def test_dedup_prevents_duplicate_by_source_record_id(self, db, test_user, mock_celery):
        from app.discovery.models.job_result import DiscoveryJobResult
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        # Same source_record_id in the batch
        c1 = _make_candidate(source_record_id="shared-id-001")
        c2 = _make_candidate(source_record_id="shared-id-001")  # duplicate

        DiscoveryOrchestrator().mark_source_completed(db, js.id, [c1, c2])

        results = db.query(DiscoveryJobResult).filter(
            DiscoveryJobResult.job_source_id == js.id
        ).all()
        assert len(results) == 1  # only one persisted


# ══════════════════════════════════════════════════════════════════════════════
# F. SOURCE FAILURE ISOLATION
# ══════════════════════════════════════════════════════════════════════════════


class TestSourceFailureIsolation:
    def test_one_source_failure_does_not_fail_job(self, db, test_user, mock_celery):
        from app.discovery.adapters.base import AdapterError, AdapterErrorCode
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        for s in sources:
            s.status = DiscoveryJobSourceStatus.RUNNING.value
            s.max_retries = 0  # no retries, go straight to terminal
        db.flush()

        orchestrator = DiscoveryOrchestrator()

        # Fail one source
        orchestrator.mark_source_failed(
            db,
            sources[0].id,
            AdapterError(
                source_id=sources[0].source_id,
                error_code=AdapterErrorCode.UNKNOWN,
                message="Network error",
                is_retryable=False,
            ),
        )

        # Complete the other
        orchestrator.mark_source_completed(db, sources[1].id, [_make_candidate()])

        db.refresh(job)
        # Job should be PARTIAL (one success, one failure), not FAILED
        assert job.status == DiscoveryJobStatus.PARTIAL.value
        assert job.failed_sources == 1
        assert job.completed_sources == 1

    def test_all_sources_fail_sets_job_failed(self, db, test_user, mock_celery):
        from app.discovery.adapters.base import AdapterError, AdapterErrorCode
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        for s in sources:
            s.status = DiscoveryJobSourceStatus.RUNNING.value
            s.max_retries = 0
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        error = AdapterError(
            source_id="x",
            error_code=AdapterErrorCode.UNKNOWN,
            message="Fatal",
            is_retryable=False,
        )
        for s in sources:
            orchestrator.mark_source_failed(db, s.id, error)

        db.refresh(job)
        assert job.status == DiscoveryJobStatus.FAILED.value

    def test_source_error_details_are_stored(self, db, test_user, mock_celery):
        from app.discovery.adapters.base import AdapterError, AdapterErrorCode
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        js.max_retries = 0
        db.flush()

        error_message = "DNS resolution failed for target host"
        DiscoveryOrchestrator().mark_source_failed(
            db,
            js.id,
            AdapterError(
                source_id=js.source_id,
                error_code=AdapterErrorCode.TIMEOUT,
                message=error_message,
                is_retryable=False,
            ),
        )

        db.refresh(js)
        assert js.error_code == AdapterErrorCode.TIMEOUT.value
        assert error_message in (js.error_message or "")

    def test_empty_result_counts_as_success(self, db, test_user, mock_celery):
        from app.discovery.adapters.base import AdapterError, AdapterErrorCode
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        DiscoveryOrchestrator().mark_source_failed(
            db,
            js.id,
            AdapterError(
                source_id=js.source_id,
                error_code=AdapterErrorCode.EMPTY_RESULT,
                message="No results found",
                is_retryable=False,
            ),
        )

        db.refresh(job)
        db.refresh(js)
        # EMPTY_RESULT routes through mark_source_completed with empty candidates
        assert js.status == DiscoveryJobSourceStatus.SUCCESS.value
        assert job.status == DiscoveryJobStatus.COMPLETED.value  # all sources done


# ══════════════════════════════════════════════════════════════════════════════
# G. JOB FINALIZATION
# ══════════════════════════════════════════════════════════════════════════════


class TestJobFinalization:
    def test_all_sources_success_sets_completed(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        for s in sources:
            s.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        for s in sources:
            orchestrator.mark_source_completed(db, s.id, [_make_candidate(s.source_id)])

        db.refresh(job)
        assert job.status == DiscoveryJobStatus.COMPLETED.value
        assert job.completed_at is not None

    def test_finalize_job_if_ready_idempotent(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        orchestrator.mark_source_completed(db, js.id, [_make_candidate()])

        db.refresh(job)
        assert job.status == DiscoveryJobStatus.COMPLETED.value
        completed_at_first = job.completed_at

        # Second finalize call — should be a no-op
        result = orchestrator.finalize_job_if_ready(db, job.id)
        assert result is False  # already terminal

        db.refresh(job)
        assert job.completed_at == completed_at_first  # unchanged

    def test_finalize_does_not_run_while_sources_pending(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        # Only one source set to running; other still PENDING
        sources[0].status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        orchestrator.mark_source_completed(db, sources[0].id, [_make_candidate()])

        db.refresh(job)
        # Job still has one PENDING source — must NOT be finalized yet
        assert job.status in (DiscoveryJobStatus.RUNNING.value, DiscoveryJobStatus.PENDING.value)


# ══════════════════════════════════════════════════════════════════════════════
# H. PARTIAL RESULTS
# ══════════════════════════════════════════════════════════════════════════════


class TestPartialResults:
    def test_results_available_before_job_completes(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.models.job_result import DiscoveryJobResult
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        for s in sources:
            s.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        # Complete only the first source
        orchestrator = DiscoveryOrchestrator()
        orchestrator.mark_source_completed(
            db, sources[0].id, [_make_candidate() for _ in range(3)]
        )

        # Second source still running — job not finalized
        db.refresh(job)
        assert job.status == DiscoveryJobStatus.RUNNING.value

        # But results ARE available
        result_count = db.query(DiscoveryJobResult).filter(
            DiscoveryJobResult.job_id == job.id
        ).count()
        assert result_count == 3

    def test_result_count_increases_as_sources_finish(self, db, test_user, mock_celery):
        from app.discovery.models.job import DiscoveryJob
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        for s in sources:
            s.status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        orchestrator = DiscoveryOrchestrator()

        orchestrator.mark_source_completed(db, sources[0].id, [_make_candidate()] * 2)
        db.refresh(job)
        assert job.result_count == 2

        orchestrator.mark_source_completed(db, sources[1].id, [_make_candidate()] * 4)
        db.refresh(job)
        assert job.result_count == 6


# ══════════════════════════════════════════════════════════════════════════════
# I. REFRESH JOB PROGRESS
# ══════════════════════════════════════════════════════════════════════════════


class TestRefreshJobProgress:
    def test_refresh_recomputes_counters_from_db(self, db, test_user, mock_celery):
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()

        # Manually set states without using orchestrator (simulate DB inconsistency)
        sources[0].status = DiscoveryJobSourceStatus.SUCCESS.value
        sources[1].status = DiscoveryJobSourceStatus.FAILED.value
        # Also manually corrupt the counters
        job.completed_sources = 0
        job.failed_sources = 0
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        refreshed = orchestrator.refresh_job_progress(db, job.id)

        # refresh_job_progress should recompute from actual source states
        assert refreshed.completed_sources == 1
        assert refreshed.failed_sources == 1

    def test_refresh_is_idempotent(self, db, test_user, mock_celery):
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        orchestrator = DiscoveryOrchestrator()

        job1 = orchestrator.refresh_job_progress(db, job.id)
        job2 = orchestrator.refresh_job_progress(db, job.id)

        assert job1.completed_sources == job2.completed_sources
        assert job1.failed_sources == job2.failed_sources
        assert job1.result_count == job2.result_count

    def test_refresh_computes_active_sources(self, db, test_user, mock_celery):
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id, sources=["dataset_stub", "directory_stub"])
        sources = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).all()
        sources[0].status = DiscoveryJobSourceStatus.FETCHING.value
        sources[1].status = DiscoveryJobSourceStatus.RUNNING.value
        db.flush()

        refreshed = DiscoveryOrchestrator().refresh_job_progress(db, job.id)
        assert refreshed.active_sources == 2


# ══════════════════════════════════════════════════════════════════════════════
# J. RETRY MODEL
# ══════════════════════════════════════════════════════════════════════════════


class TestRetryModel:
    def test_retryable_error_schedules_retry_not_terminal(self, db, test_user, mock_celery):
        from app.discovery.adapters.base import AdapterError, AdapterErrorCode
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        js.max_retries = 3
        js.retry_count = 0
        db.flush()

        with patch.object(DiscoveryOrchestrator, "_dispatch_retry") as mock_retry:
            DiscoveryOrchestrator().mark_source_failed(
                db,
                js.id,
                AdapterError(
                    source_id=js.source_id,
                    error_code=AdapterErrorCode.TIMEOUT,
                    message="Connection timeout",
                    is_retryable=True,
                ),
            )
            mock_retry.assert_called_once()

        db.refresh(js)
        # Should be in retry-queue state, not terminal
        terminal_statuses = {"success", "failed", "exhausted", "parse_error", "skipped", "timeout"}
        assert js.status not in terminal_statuses
        assert js.retry_count == 1

    def test_exhausted_after_max_retries(self, db, test_user, mock_celery):
        from app.discovery.adapters.base import AdapterError, AdapterErrorCode
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        js.max_retries = 2
        js.retry_count = 2  # already at max
        db.flush()

        with patch.object(DiscoveryOrchestrator, "_dispatch_retry"):
            DiscoveryOrchestrator().mark_source_failed(
                db,
                js.id,
                AdapterError(
                    source_id=js.source_id,
                    error_code=AdapterErrorCode.TIMEOUT,
                    message="Still timing out",
                    is_retryable=True,
                ),
            )

        db.refresh(js)
        assert js.status == DiscoveryJobSourceStatus.EXHAUSTED.value

    def test_parse_error_is_never_retried(self, db, test_user, mock_celery):
        from app.discovery.adapters.base import AdapterError, AdapterErrorCode
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        js = db.query(DiscoveryJobSource).filter(
            DiscoveryJobSource.job_id == job.id
        ).first()
        js.status = DiscoveryJobSourceStatus.RUNNING.value
        js.max_retries = 5  # many retries allowed
        js.retry_count = 0
        db.flush()

        with patch.object(DiscoveryOrchestrator, "_dispatch_retry") as mock_retry:
            DiscoveryOrchestrator().mark_source_failed(
                db,
                js.id,
                AdapterError(
                    source_id=js.source_id,
                    error_code=AdapterErrorCode.PARSE_ERROR,
                    message="Schema mismatch",
                    is_retryable=True,  # adapter says retryable, but policy overrides
                ),
            )
            mock_retry.assert_not_called()

        db.refresh(js)
        assert js.status == DiscoveryJobSourceStatus.PARSE_ERROR.value


# ══════════════════════════════════════════════════════════════════════════════
# K. WATCHDOG
# ══════════════════════════════════════════════════════════════════════════════


class TestWatchdog:
    def test_detect_stuck_jobs_marks_stuck(self, db, test_user):
        from datetime import timedelta

        from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        job.status = DiscoveryJobStatus.RUNNING.value
        # Simulate a job that hasn't been updated in 35 minutes
        old_time = datetime.utcnow() - timedelta(minutes=35)
        job.updated_at = old_time
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        stuck_ids = orchestrator.detect_stuck_jobs(db, stuck_threshold_minutes=30)

        assert job.id in stuck_ids
        db.refresh(job)
        assert job.status == DiscoveryJobStatus.STUCK.value

    def test_fresh_jobs_not_marked_stuck(self, db, test_user):
        from app.discovery.models.job import DiscoveryJobStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job = _make_job(db, test_user.id)
        job.status = DiscoveryJobStatus.RUNNING.value
        # Recent update — should NOT be stuck
        db.flush()

        stuck_ids = DiscoveryOrchestrator().detect_stuck_jobs(db, stuck_threshold_minutes=30)
        assert job.id not in stuck_ids


# ══════════════════════════════════════════════════════════════════════════════
# L. ADAPTER LAYER SMOKE TESTS
# ══════════════════════════════════════════════════════════════════════════════


class TestAdapterLayer:
    def test_dataset_stub_returns_candidates(self):
        from app.discovery.adapters.base import (
            AdapterContext,
            DiscoveryQuery,
            RawResponse,
        )
        from app.discovery.adapters.dataset_stub import DatasetAdapterStub
        from app.discovery.adapters.factory import SourceConfig

        adapter = DatasetAdapterStub(config=SourceConfig(source_id="dataset_stub"))
        query = DiscoveryQuery(query="tech", industry="Technology", max_results=10)
        context = AdapterContext(job_id="test", job_source_id="test")

        specs = adapter.build_search_requests(query, context)
        assert len(specs) >= 1

        raw = RawResponse(
            status_code=200,
            headers={},
            body=b"",
            fetched_at=datetime.utcnow(),
            source_url=specs[0].url,
            fetch_duration_ms=0,
            metadata={},
        )
        result = adapter.parse_search_response(raw, query)
        assert isinstance(result.candidates, list)

    def test_directory_stub_returns_candidates(self):
        from app.discovery.adapters.base import (
            AdapterContext,
            DiscoveryQuery,
            RawResponse,
        )
        from app.discovery.adapters.directory_stub import DirectoryAdapterStub
        from app.discovery.adapters.factory import SourceConfig

        adapter = DirectoryAdapterStub(config=SourceConfig(source_id="directory_stub"))
        query = DiscoveryQuery(query="software", max_results=5)
        context = AdapterContext(job_id="test", job_source_id="test")

        specs = adapter.build_search_requests(query, context)
        assert len(specs) >= 1

        import json

        raw = RawResponse(
            status_code=200,
            headers={"content-type": "application/json"},
            body=json.dumps({}).encode(),
            fetched_at=datetime.utcnow(),
            source_url=specs[0].url,
            fetch_duration_ms=0,
            metadata=specs[0].metadata,
        )
        result = adapter.parse_search_response(raw, query)
        assert isinstance(result.candidates, list)

    def test_factory_raises_on_unknown_adapter(self):
        from app.discovery.adapters.factory import AdapterFactory

        with pytest.raises((KeyError, ValueError)):
            AdapterFactory.get("nonexistent_source_xyz")

    def test_all_registered_adapters_loadable(self):
        from app.discovery.adapters.factory import AdapterFactory

        ids = AdapterFactory.registered_ids()
        assert len(ids) > 0
        for sid in ids:
            adapter = AdapterFactory.get(sid)
            meta = adapter.source_metadata
            caps = adapter.capabilities
            assert meta.source_id == sid
            assert caps is not None


# ══════════════════════════════════════════════════════════════════════════════
# M. API INTEGRATION (mocked Celery)
# ══════════════════════════════════════════════════════════════════════════════


@pytest.fixture(scope="module")
def api_client():
    """
    Module-scoped FastAPI test client with SQLite override.
    Uses conftest session fixtures.
    """
    from fastapi.testclient import TestClient
    from unittest.mock import patch, MagicMock

    os.environ.setdefault("DATABASE_URL", "sqlite:///./test_discovery.db")

    with patch("redis.from_url", return_value=MagicMock(ping=lambda: True, set=MagicMock(), get=lambda k: None, delete=MagicMock())):
        with patch("app.services.search_service._redis"):
            with patch("app.services.analysis_service._redis"):
                import app.db.all_models  # noqa
                from app.db.base import Base
                from app.db.session import get_db
                from app.main import app

                engine2 = create_engine(
                    TEST_DB_URL, connect_args={"check_same_thread": False}
                )
                Base.metadata.create_all(bind=engine2)
                SessionLocal2 = sessionmaker(autocommit=False, autoflush=False, bind=engine2)

                def override_get_db():
                    db = SessionLocal2()
                    try:
                        yield db
                    finally:
                        db.close()

                app.dependency_overrides[get_db] = override_get_db
                try:
                    app.state.limiter._enabled = False
                except Exception:
                    pass

                with TestClient(app, raise_server_exceptions=False) as client:
                    yield client, SessionLocal2


@pytest.fixture()
def api_auth(api_client):
    """Register + login, return headers."""
    client, _ = api_client
    email = f"api_test_{uuid.uuid4().hex[:6]}@discovery.test"
    password = "testpass123"
    reg = client.post("/auth/register", json={"email": email, "password": password})
    assert reg.status_code in (200, 201, 400), reg.text
    login = client.post("/auth/login", json={"email": email, "password": password})
    assert login.status_code == 200, login.text
    token = login.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


class TestDiscoveryAPI:
    def test_launch_discovery_returns_202(self, api_client, api_auth):
        client, _ = api_client
        with patch("app.api.search_v2.start_discovery_job") as mock_task:
            mock_task.apply_async = MagicMock(return_value=MagicMock(id="mock-id"))
            resp = client.post(
                "/search/discovery",
                json={
                    "query": "fintech startups",
                    "industry": "Finance",
                    "max_results": 10,
                    "source_ids": ["dataset_stub"],
                },
                headers=api_auth,
            )
        assert resp.status_code == 202, resp.text
        data = resp.json()
        assert "job_id" in data
        assert data["status"] == "pending"
        assert data["total_sources"] == 1

    def test_launch_discovery_requires_query(self, api_client, api_auth):
        client, _ = api_client
        resp = client.post(
            "/search/discovery",
            json={"industry": "Finance"},
            headers=api_auth,
        )
        assert resp.status_code == 422

    def test_get_discovery_job_status(self, api_client, api_auth):
        client, SessionLocal2 = api_client
        with patch("app.api.search_v2.start_discovery_job") as mock_task:
            mock_task.apply_async = MagicMock(return_value=MagicMock(id="mock-id"))
            create_resp = client.post(
                "/search/discovery",
                json={"query": "software companies", "source_ids": ["dataset_stub"]},
                headers=api_auth,
            )
        assert create_resp.status_code == 202
        job_id = create_resp.json()["job_id"]

        status_resp = client.get(f"/search/discovery/{job_id}", headers=api_auth)
        assert status_resp.status_code == 200
        data = status_resp.json()
        assert data["status"] == "pending"
        assert "total_sources" in data
        assert "completed_sources" in data
        assert "result_count" in data
        assert "progress_pct" in data
        assert "has_partial_results" in data

    def test_get_discovery_results_returns_paginated_list(self, api_client, api_auth):
        client, _ = api_client
        with patch("app.api.search_v2.start_discovery_job") as mock_task:
            mock_task.apply_async = MagicMock(return_value=MagicMock(id="mock-id"))
            create_resp = client.post(
                "/search/discovery",
                json={"query": "ecommerce", "source_ids": ["dataset_stub"]},
                headers=api_auth,
            )
        job_id = create_resp.json()["job_id"]

        results_resp = client.get(
            f"/search/discovery/{job_id}/results?page=1&limit=10",
            headers=api_auth,
        )
        assert results_resp.status_code == 200
        data = results_resp.json()
        assert "items" in data
        assert "total" in data
        assert "page" in data
        assert "limit" in data
        assert "has_partial_results" in data
        assert isinstance(data["items"], list)

    def test_get_discovery_job_not_found(self, api_client, api_auth):
        client, _ = api_client
        fake_id = str(uuid.uuid4())
        resp = client.get(f"/search/discovery/{fake_id}", headers=api_auth)
        assert resp.status_code == 404

    def test_cancel_discovery_job(self, api_client, api_auth):
        client, _ = api_client
        with patch("app.api.search_v2.start_discovery_job") as mock_task:
            mock_task.apply_async = MagicMock(return_value=MagicMock(id="mock-id"))
            create_resp = client.post(
                "/search/discovery",
                json={"query": "to cancel", "source_ids": ["dataset_stub"]},
                headers=api_auth,
            )
        job_id = create_resp.json()["job_id"]

        cancel_resp = client.delete(f"/search/discovery/{job_id}", headers=api_auth)
        assert cancel_resp.status_code == 200
        data = cancel_resp.json()
        assert data["status"] == "cancelled"

    def test_database_search_returns_results(self, api_client, api_auth):
        client, _ = api_client
        resp = client.post(
            "/search/database",
            json={"query": "test", "page": 1, "limit": 10},
            headers=api_auth,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["mode"] == "database"
        assert "items" in data
        assert "total" in data

    def test_discovery_requires_auth(self, api_client):
        client, _ = api_client
        resp = client.post("/search/discovery", json={"query": "test"})
        assert resp.status_code == 403
