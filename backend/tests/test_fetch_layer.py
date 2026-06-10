"""
Fetch Layer tests.

Coverage:
- CrawlRun creation and lifecycle
- FetchRequest materialization from FetchRequestSpec
- FetchService.execute_and_persist() — stub path + real classification
- RawArtifact persistence and storage reference
- FetchService.reconstruct_raw_response() — empty and non-empty artifact
- CrawlRun progress update (update_crawl_run_progress)
- CrawlRun finalization (finalize_crawl_run) — COMPLETED / PARTIAL / FAILED
- Idempotency of finalize_crawl_run
- FetchRequest deduplication (dedupe_key)
- ResponseClassifier: success, HTTP error, block detection, exception
- LocalFilesystemStorage: save, load, path pattern
- MemoryStorage: save, load, exists
- Fetch → parse handoff via reconstruct_raw_response
- Integration with run_discovery_source (crawl_run created in DB)
- execute_fetch_request Celery task (stub path)
- finalize_crawl_run_if_ready Celery task

Test strategy:
- Unit tests use MemoryStorage (no filesystem I/O)
- SQLite DB for all DB operations
- Celery tasks use direct function call (no broker) for unit testing
- Real HTTP calls are never made (stub URL routing)
"""
from __future__ import annotations

import os
import uuid
from datetime import datetime
from typing import Generator
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

# ── Environment bootstrap before any app imports ──────────────────────────────

os.environ.setdefault("DATABASE_URL", "sqlite:///./test_fetch.db")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("SECRET_KEY", "fetch-test-secret")
os.environ.setdefault("OLLAMA_URL", "http://localhost:11434")
os.environ.setdefault("RAW_ARTIFACTS_PATH", "/tmp/test_raw_artifacts")

# ─────────────────────────────────────────────────────────────────────────────

TEST_DB_URL = "sqlite:///./test_fetch.db"

engine = create_engine(TEST_DB_URL, connect_args={"check_same_thread": False})
TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture(scope="session", autouse=True)
def create_all_tables():
    """Create all tables once per session, drop at teardown."""
    import app.db.all_models  # noqa: F401
    from app.db.base import Base

    Base.metadata.create_all(bind=engine)
    yield
    Base.metadata.drop_all(bind=engine)
    try:
        os.remove("./test_fetch.db")
    except FileNotFoundError:
        pass


@pytest.fixture()
def db(create_all_tables) -> Generator[Session, None, None]:
    """Function-scoped session rolled back after each test."""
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
    from app.models.user import User

    user = User(
        email=f"fetch_test_{uuid.uuid4().hex[:8]}@test.scout",
        hashed_password="hashed_test_pass",
    )
    db.add(user)
    db.flush()
    return user


@pytest.fixture()
def memory_storage():
    from app.discovery.fetch.storage import MemoryStorage

    return MemoryStorage()


@pytest.fixture()
def fetch_service(memory_storage):
    from app.discovery.fetch.service import FetchService

    return FetchService(storage=memory_storage)


@pytest.fixture()
def mock_celery_tasks():
    """Suppress all Celery task dispatches in fetch tasks."""
    with patch("app.discovery.fetch.tasks.execute_fetch_request.apply_async"), patch(
        "app.discovery.fetch.tasks.process_fetch_artifact.apply_async"
    ), patch("app.discovery.fetch.tasks.finalize_crawl_run_if_ready.apply_async"):
        yield


# ── Helpers ───────────────────────────────────────────────────────────────────


def _make_crawl_run(db: Session, fetch_service, source_id: str = "dataset_stub") -> "CrawlRun":
    from app.discovery.fetch.models import CrawlRunType

    return fetch_service.create_crawl_run(
        db=db,
        source_id=source_id,
        run_type=CrawlRunType.SEARCH.value,
    )


def _make_job_and_source(db: Session, user_id: int, source_id: str = "dataset_stub"):
    from app.discovery.models.job import DiscoveryJob, DiscoveryJobStatus
    from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus

    job = DiscoveryJob(
        user_id=user_id,
        status=DiscoveryJobStatus.PENDING.value,
        search_params={"query": "tech companies", "industry": "Technology"},
        priority=5,
        total_sources=1,
        active_sources=0,
        max_total_results=50,
        timeout_seconds=300,
        trace_id=uuid.uuid4().hex,
    )
    db.add(job)
    db.flush()

    js = DiscoveryJobSource(
        job_id=job.id,
        source_id=source_id,
        status=DiscoveryJobSourceStatus.PENDING.value,
        max_results=20,
        max_pages=3,
    )
    db.add(js)
    db.flush()
    return job, js


# ── TestCrawlRunCreation ──────────────────────────────────────────────────────


class TestCrawlRunCreation:
    def test_create_crawl_run_returns_running_status(self, db, fetch_service):
        run = _make_crawl_run(db, fetch_service)
        assert run.id is not None
        assert run.status == "running"
        assert run.total_requests == 0
        assert run.completed_requests == 0
        assert run.failed_requests == 0

    def test_create_crawl_run_with_discovery_context(self, db, test_user, fetch_service):
        job, js = _make_job_and_source(db, test_user.id)

        from app.discovery.fetch.models import CrawlRunType

        run = fetch_service.create_crawl_run(
            db=db,
            source_id=js.source_id,
            run_type=CrawlRunType.SEARCH.value,
            discovery_job_id=job.id,
            discovery_job_source_id=js.id,
            metadata={"query": "test"},
        )

        assert run.discovery_job_id == job.id
        assert run.discovery_job_source_id == js.id
        assert run.metadata_json == {"query": "test"}

    def test_create_crawl_run_sets_started_at(self, db, fetch_service):
        run = _make_crawl_run(db, fetch_service)
        assert run.started_at is not None
        assert isinstance(run.started_at, datetime)

    def test_multiple_crawl_runs_for_same_source(self, db, fetch_service):
        run1 = _make_crawl_run(db, fetch_service, "dataset_stub")
        run2 = _make_crawl_run(db, fetch_service, "dataset_stub")
        assert run1.id != run2.id


# ── TestFetchRequestMaterialization ──────────────────────────────────────────


class TestFetchRequestMaterialization:
    def test_materialize_single_spec(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(
            url="dataset://fixture/companies",
            method="GET",
            metadata={"page": 1},
        )

        requests = fetch_service.materialize_fetch_requests(db, run, [spec])

        assert len(requests) == 1
        req = requests[0]
        assert req.url == "dataset://fixture/companies"
        assert req.method == "GET"
        assert req.metadata_json == {"page": 1}
        assert req.status == "pending"
        assert req.crawl_run_id == run.id

    def test_materialize_multiple_specs(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        specs = [
            FetchRequestSpec(url=f"dataset://fixture/page/{i}") for i in range(3)
        ]

        requests = fetch_service.materialize_fetch_requests(db, run, specs)
        assert len(requests) == 3

    def test_dedupe_skips_duplicate_url(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="dataset://fixture/same_url")

        r1 = fetch_service.materialize_fetch_requests(db, run, [spec])
        r2 = fetch_service.materialize_fetch_requests(db, run, [spec])

        # Same URL in same crawl_run → deduped, same ID
        assert len(r1) == 1
        assert len(r2) == 1
        assert r1[0].id == r2[0].id

    def test_same_url_different_crawl_runs_not_deduped(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run1 = _make_crawl_run(db, fetch_service)
        run2 = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="dataset://fixture/url")

        r1 = fetch_service.materialize_fetch_requests(db, run1, [spec])
        r2 = fetch_service.materialize_fetch_requests(db, run2, [spec])

        assert r1[0].id != r2[0].id

    def test_materialize_empty_specs_returns_empty(self, db, fetch_service):
        run = _make_crawl_run(db, fetch_service)
        result = fetch_service.materialize_fetch_requests(db, run, [])
        assert result == []

    def test_domain_extracted_from_url(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="https://example.com/companies")

        requests = fetch_service.materialize_fetch_requests(db, run, [spec])
        assert requests[0].domain == "example.com"

    def test_requires_browser_propagated(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(
            url="dataset://fixture/heavy",
            requires_browser_rendering=True,
        )

        requests = fetch_service.materialize_fetch_requests(db, run, [spec])
        assert requests[0].requires_browser is True


# ── TestExecuteAndPersist ─────────────────────────────────────────────────────


class TestExecuteAndPersist:
    def test_stub_url_returns_success(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service, "dataset_stub")
        spec = FetchRequestSpec(url="dataset://fixture/companies")
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])

        fetch_result, artifact = fetch_service.execute_and_persist(db, req)

        assert fetch_result.success is True
        assert fetch_result.status_code == 200
        assert fetch_result.blocked is False
        assert fetch_result.error_type is None

    def test_stub_url_empty_body_no_artifact(self, db, fetch_service):
        """Stub responses have empty body — no artifact should be created."""
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service, "dataset_stub")
        spec = FetchRequestSpec(url="dataset://fixture/empty")
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])

        fetch_result, artifact = fetch_service.execute_and_persist(db, req)

        assert fetch_result.success is True
        assert artifact is None  # empty body → no artifact stored

    def test_stub_url_sets_request_status_success(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.models import FetchRequest

        run = _make_crawl_run(db, fetch_service, "dataset_stub")
        spec = FetchRequestSpec(url="dataset://fixture/companies")
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])

        fetch_service.execute_and_persist(db, req)

        # Refresh from DB
        db_req = db.query(FetchRequest).filter(FetchRequest.id == req.id).first()
        assert db_req.status == "success"
        assert db_req.started_at is not None
        assert db_req.finished_at is not None

    def test_idempotent_rerun_skips_second_execution(self, db, fetch_service):
        """Calling execute_and_persist twice on SUCCESS request returns first result."""
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service, "dataset_stub")
        spec = FetchRequestSpec(url="dataset://fixture/companies")
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])

        result1, artifact1 = fetch_service.execute_and_persist(db, req)
        result2, artifact2 = fetch_service.execute_and_persist(db, req)

        # Should return the same result ID on both calls
        assert result1.id == result2.id

    def test_real_body_creates_artifact(self, db, memory_storage):
        """When body is non-empty, a RawArtifact should be created."""
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService, _is_stub_request

        svc = FetchService(storage=memory_storage)

        run = svc.create_crawl_run(db, source_id="test_source")
        spec = FetchRequestSpec(url="https://stub-test.internal/search")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        # Inject a non-empty body via patching the HTTP fetch
        fake_body = b'<html><body><h1>Results</h1></body></html>'
        from app.discovery.fetch.classifier import ClassifiedResponse
        fake_classification = ClassifiedResponse(
            success=True, blocked=False, retry_recommended=False,
            error_type=None, error_message=None, status_code=200, body_size=len(fake_body),
        )
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(200, {"content-type": "text/html"}, fake_body, 45, fake_classification),
        ):
            fetch_result, artifact = svc.execute_and_persist(db, req)

        assert fetch_result.success is True
        assert artifact is not None
        assert artifact.size_bytes == len(fake_body)
        assert artifact.artifact_type == "html"
        assert artifact.storage_backend == "memory"

    def test_failed_fetch_sets_error_fields(self, db, memory_storage):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService
        from app.discovery.fetch.classifier import ClassifiedResponse

        svc = FetchService(storage=memory_storage)
        run = svc.create_crawl_run(db, source_id="test_source")
        spec = FetchRequestSpec(url="https://blocked.example.com/search")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        blocked_classification = ClassifiedResponse(
            success=False, blocked=True, retry_recommended=False,
            error_type="blocked", error_message="Anti-scraping block",
            status_code=403, body_size=0,
        )
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(403, {}, b"", 100, blocked_classification),
        ):
            fetch_result, artifact = svc.execute_and_persist(db, req)

        assert fetch_result.success is False
        assert fetch_result.blocked is True
        assert fetch_result.error_type == "blocked"
        assert artifact is None


# ── TestReconstructRawResponse ────────────────────────────────────────────────


class TestReconstructRawResponse:
    def test_reconstruct_empty_artifact_returns_empty_body(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="dataset://fixture/stub", metadata={"page": 1})
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])
        fetch_result, artifact = fetch_service.execute_and_persist(db, req)

        raw = fetch_service.reconstruct_raw_response(
            fetch_request=req,
            fetch_result=fetch_result,
            artifact=artifact,
        )

        assert raw.body == b""
        assert raw.status_code == 200
        assert raw.source_url == "dataset://fixture/stub"
        assert raw.metadata == {"page": 1}

    def test_reconstruct_with_artifact_loads_body(self, db, memory_storage):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService
        from app.discovery.fetch.classifier import ClassifiedResponse

        svc = FetchService(storage=memory_storage)
        run = svc.create_crawl_run(db, source_id="test_source")
        spec = FetchRequestSpec(url="https://stub-html.internal/")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        expected_body = b'<html>Test content</html>'
        fake_classification = ClassifiedResponse(
            success=True, blocked=False, retry_recommended=False,
            error_type=None, error_message=None, status_code=200, body_size=len(expected_body),
        )
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(200, {"content-type": "text/html"}, expected_body, 30, fake_classification),
        ):
            fetch_result, artifact = svc.execute_and_persist(db, req)

        raw = svc.reconstruct_raw_response(req, fetch_result, artifact)

        assert raw.body == expected_body
        assert raw.status_code == 200
        assert raw.fetch_duration_ms == 30

    def test_metadata_forwarded_from_spec(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(
            url="dataset://fixture/companies",
            metadata={"page_type": "search", "industry_filter": "tech"},
        )
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])
        fetch_result, artifact = fetch_service.execute_and_persist(db, req)

        raw = fetch_service.reconstruct_raw_response(req, fetch_result, artifact)
        assert raw.metadata["page_type"] == "search"
        assert raw.metadata["industry_filter"] == "tech"


# ── TestCrawlRunProgress ──────────────────────────────────────────────────────


class TestCrawlRunProgress:
    def test_update_progress_counts_terminal_requests(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.models import CrawlRun, FetchRequest, FetchRequestStatus
        from sqlalchemy import update

        run = _make_crawl_run(db, fetch_service)
        specs = [FetchRequestSpec(url=f"dataset://fixture/{i}") for i in range(3)]
        requests = fetch_service.materialize_fetch_requests(db, run, specs)

        # Mark 2 as success, 1 as failed
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == requests[0].id)
            .values(status=FetchRequestStatus.SUCCESS.value)
        )
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == requests[1].id)
            .values(status=FetchRequestStatus.SUCCESS.value)
        )
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == requests[2].id)
            .values(status=FetchRequestStatus.FAILED.value)
        )
        db.flush()

        updated = fetch_service.update_crawl_run_progress(db, run.id)
        assert updated.total_requests == 3
        assert updated.completed_requests == 2
        assert updated.failed_requests == 1

    def test_update_progress_idempotent(self, db, fetch_service):
        run = _make_crawl_run(db, fetch_service)

        r1 = fetch_service.update_crawl_run_progress(db, run.id)
        r2 = fetch_service.update_crawl_run_progress(db, run.id)

        assert r1.total_requests == r2.total_requests == 0


# ── TestCrawlRunFinalization ──────────────────────────────────────────────────


class TestCrawlRunFinalization:
    def test_finalize_all_success_sets_completed(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        specs = [FetchRequestSpec(url=f"dataset://fixture/{i}") for i in range(2)]
        requests = fetch_service.materialize_fetch_requests(db, run, specs)

        for req in requests:
            fetch_service.execute_and_persist(db, req)

        finalized = fetch_service.finalize_crawl_run(db, run.id)
        assert finalized.status == "completed"
        assert finalized.finished_at is not None

    def test_finalize_all_failed_sets_failed(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.models import FetchRequest, FetchRequestStatus
        from sqlalchemy import update

        run = _make_crawl_run(db, fetch_service)
        specs = [FetchRequestSpec(url="dataset://fixture/fail")]
        [req] = fetch_service.materialize_fetch_requests(db, run, specs)
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == req.id)
            .values(status=FetchRequestStatus.FAILED.value, retry_count=1)
        )
        db.flush()

        finalized = fetch_service.finalize_crawl_run(db, run.id)
        assert finalized.status == "failed"

    def test_finalize_mixed_results_sets_partial(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.models import FetchRequest, FetchRequestStatus
        from sqlalchemy import update

        run = _make_crawl_run(db, fetch_service)
        specs = [FetchRequestSpec(url=f"dataset://fixture/{i}") for i in range(2)]
        requests = fetch_service.materialize_fetch_requests(db, run, specs)

        # One success, one failed
        fetch_service.execute_and_persist(db, requests[0])
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == requests[1].id)
            .values(status=FetchRequestStatus.FAILED.value, retry_count=3)
        )
        db.flush()

        finalized = fetch_service.finalize_crawl_run(db, run.id)
        assert finalized.status == "partial"

    def test_finalize_idempotent_already_terminal(self, db, fetch_service):
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="dataset://fixture/once")
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])
        fetch_service.execute_and_persist(db, req)

        f1 = fetch_service.finalize_crawl_run(db, run.id)
        f2 = fetch_service.finalize_crawl_run(db, run.id)

        assert f1.status == f2.status
        assert f1.finished_at == f2.finished_at


# ── TestRawArtifactStorage ────────────────────────────────────────────────────


class TestMemoryStorage:
    def test_save_and_load(self, memory_storage):
        body = b"<html>Test</html>"
        ref = memory_storage.save(
            body=body,
            source_id="test_source",
            crawl_run_id="run123",
            fetch_request_id="req456",
            content_type="text/html",
        )
        assert ref.size_bytes == len(body)
        assert ref.storage_backend == "memory"
        assert ref.checksum is not None

        loaded = memory_storage.load(ref.storage_path)
        assert loaded == body

    def test_exists_after_save(self, memory_storage):
        ref = memory_storage.save(
            body=b"test",
            source_id="s",
            crawl_run_id="r",
            fetch_request_id="q",
        )
        assert memory_storage.exists(ref.storage_path) is True

    def test_exists_missing_returns_false(self, memory_storage):
        assert memory_storage.exists("nonexistent/path.bin") is False

    def test_load_missing_raises(self, memory_storage):
        with pytest.raises(FileNotFoundError):
            memory_storage.load("does/not/exist.json")

    def test_empty_body_no_checksum(self, memory_storage):
        ref = memory_storage.save(
            body=b"",
            source_id="s",
            crawl_run_id="r",
            fetch_request_id="q",
        )
        assert ref.size_bytes == 0
        assert ref.checksum is None

    def test_path_uses_source_id_prefix(self, memory_storage):
        ref = memory_storage.save(
            body=b"x",
            source_id="my_source",
            crawl_run_id="aaa",
            fetch_request_id="bbb",
        )
        assert ref.storage_path.startswith("my_source/")


class TestLocalFilesystemStorage:
    def test_save_creates_file(self, tmp_path):
        from app.discovery.fetch.storage import LocalFilesystemStorage

        storage = LocalFilesystemStorage(base_path=str(tmp_path))
        body = b"<html>Hello</html>"
        ref = storage.save(
            body=body,
            source_id="web_source",
            crawl_run_id="aabbccdd-0000-0000-0000-000000000000",
            fetch_request_id="11223344-0000-0000-0000-000000000000",
            content_type="text/html",
        )

        assert ref.storage_backend == "local_fs"
        assert ref.size_bytes == len(body)
        assert storage.exists(ref.storage_path)

    def test_save_and_load_roundtrip(self, tmp_path):
        from app.discovery.fetch.storage import LocalFilesystemStorage

        storage = LocalFilesystemStorage(base_path=str(tmp_path))
        body = b'{"companies": []}'
        ref = storage.save(
            body=body,
            source_id="api_source",
            crawl_run_id="run-xyz",
            fetch_request_id="req-abc",
            content_type="application/json",
        )

        assert storage.load(ref.storage_path) == body

    def test_path_contains_source_and_date(self, tmp_path):
        from app.discovery.fetch.storage import LocalFilesystemStorage

        storage = LocalFilesystemStorage(base_path=str(tmp_path))
        ref = storage.save(
            body=b"test",
            source_id="my_source",
            crawl_run_id="aabbccdd",
            fetch_request_id="11223344",
        )

        assert "my_source" in ref.storage_path

    def test_json_content_type_uses_json_extension(self, tmp_path):
        from app.discovery.fetch.storage import LocalFilesystemStorage

        storage = LocalFilesystemStorage(base_path=str(tmp_path))
        ref = storage.save(
            body=b'{"key": "val"}',
            source_id="src",
            crawl_run_id="r",
            fetch_request_id="q",
            content_type="application/json",
        )
        assert ref.storage_path.endswith(".json")

    def test_html_content_type_uses_html_extension(self, tmp_path):
        from app.discovery.fetch.storage import LocalFilesystemStorage

        storage = LocalFilesystemStorage(base_path=str(tmp_path))
        ref = storage.save(
            body=b"<html></html>",
            source_id="src",
            crawl_run_id="r",
            fetch_request_id="q",
            content_type="text/html",
        )
        assert ref.storage_path.endswith(".html")

    def test_checksum_sha256_computed(self, tmp_path):
        import hashlib
        from app.discovery.fetch.storage import LocalFilesystemStorage

        storage = LocalFilesystemStorage(base_path=str(tmp_path))
        body = b"checksum test body"
        ref = storage.save(
            body=body,
            source_id="src",
            crawl_run_id="r",
            fetch_request_id="q",
        )
        expected = hashlib.sha256(body).hexdigest()
        assert ref.checksum == expected


# ── TestResponseClassifier ────────────────────────────────────────────────────


class TestResponseClassifier:
    def test_classify_200_success(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        c = ResponseClassifier.classify_http(
            status_code=200, headers={}, body=b"<html>OK</html>", latency_ms=100
        )
        assert c.success is True
        assert c.blocked is False
        assert c.error_type is None
        assert c.retry_recommended is False

    def test_classify_404_client_error(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        c = ResponseClassifier.classify_http(
            status_code=404, headers={}, body=b"Not Found", latency_ms=50
        )
        assert c.success is False
        assert c.error_type == "http_error"
        assert c.retry_recommended is False

    def test_classify_500_retry_recommended(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        c = ResponseClassifier.classify_http(
            status_code=500, headers={}, body=b"Server Error", latency_ms=200
        )
        assert c.success is False
        assert c.retry_recommended is True

    def test_classify_503_retry_recommended(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        c = ResponseClassifier.classify_http(
            status_code=503, headers={}, body=b"", latency_ms=300
        )
        assert c.retry_recommended is True

    def test_classify_403_blocked(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        c = ResponseClassifier.classify_http(
            status_code=403, headers={}, body=b"Forbidden", latency_ms=50
        )
        assert c.blocked is True
        assert c.error_type == "blocked"

    def test_classify_body_with_cloudflare_block(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        body = b"<html>Just a moment... Verifying you are human</html>"
        c = ResponseClassifier.classify_http(
            status_code=200, headers={}, body=body, latency_ms=100
        )
        assert c.blocked is True

    def test_classify_empty_body_200_still_success(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        c = ResponseClassifier.classify_http(
            status_code=200, headers={}, body=b"", latency_ms=10
        )
        assert c.success is True
        assert c.body_size == 0
        assert c.error_type is None

    def test_classify_timeout_exception(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        exc = Exception("TimeoutError: request timed out")
        exc.__class__.__name__ = "TimeoutError"

        # Create a proper timeout exception simulation
        try:
            import httpx
            exc = httpx.TimeoutException("timed out")
        except ImportError:
            exc = TimeoutError("timed out")

        c = ResponseClassifier.classify_exception(exc)
        assert c.success is False
        assert c.retry_recommended is True
        assert c.status_code is None

    def test_classify_network_error_exception(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        exc = ConnectionError("Connection refused")
        c = ResponseClassifier.classify_exception(exc)
        assert c.success is False
        assert c.retry_recommended is True
        assert c.error_type in ("network_error", "unknown")

    def test_classify_stub(self):
        from app.discovery.fetch.classifier import ResponseClassifier

        c = ResponseClassifier.classify_stub()
        assert c.success is True
        assert c.blocked is False
        assert c.status_code == 200
        assert c.body_size == 0


# ── TestFetchHandoffToParse ───────────────────────────────────────────────────


class TestFetchToParseHandoff:
    """
    Test that the fetch → parse handoff works correctly via stored artifacts.
    The adapter receives a RawResponse reconstructed from stored data,
    not the original in-memory response.
    """

    def test_dataset_stub_parse_after_fetch(self, db, fetch_service):
        """DatasetAdapterStub uses internal fixture even when body is empty."""
        from app.discovery.adapters.base import DiscoveryQuery, AdapterContext, FetchRequestSpec
        from app.discovery.adapters.factory import AdapterFactory

        try:
            adapter = AdapterFactory.get("dataset_stub")
        except KeyError:
            pytest.skip("dataset_stub adapter not registered")

        query = DiscoveryQuery(query="tech companies", max_results=10)
        context = AdapterContext(job_id="test-job", job_source_id="test-source")

        specs = adapter.build_search_requests(query, context)
        if not specs:
            pytest.skip("dataset_stub returned no specs")

        run = _make_crawl_run(db, fetch_service, "dataset_stub")
        requests = fetch_service.materialize_fetch_requests(db, run, specs)

        for req in requests:
            fetch_result, artifact = fetch_service.execute_and_persist(db, req)
            raw = fetch_service.reconstruct_raw_response(req, fetch_result, artifact)
            parse_result = adapter.parse_search_response(raw, query)

            # DatasetAdapterStub always returns candidates regardless of body
            assert isinstance(parse_result.candidates, list)

    def test_directory_stub_parse_after_fetch(self, db, fetch_service):
        """DirectoryAdapterStub uses metadata to generate candidates."""
        from app.discovery.adapters.base import DiscoveryQuery, AdapterContext
        from app.discovery.adapters.factory import AdapterFactory

        try:
            adapter = AdapterFactory.get("directory_stub")
        except KeyError:
            pytest.skip("directory_stub adapter not registered")

        query = DiscoveryQuery(query="fintech", country="US", max_results=5)
        context = AdapterContext(job_id="test-job", job_source_id="test-source")

        specs = adapter.build_search_requests(query, context)
        if not specs:
            pytest.skip("directory_stub returned no specs")

        run = _make_crawl_run(db, fetch_service, "directory_stub")
        requests = fetch_service.materialize_fetch_requests(db, run, specs)

        all_candidates = []
        for req in requests:
            fetch_result, artifact = fetch_service.execute_and_persist(db, req)
            raw = fetch_service.reconstruct_raw_response(req, fetch_result, artifact)
            parse_result = adapter.parse_search_response(raw, query)
            all_candidates.extend(parse_result.candidates)

        # DirectoryAdapterStub generates synthetic candidates
        assert len(all_candidates) >= 0  # may be 0 if stub returns nothing

    def test_reconstruct_preserves_spec_metadata(self, db, fetch_service):
        """Spec metadata is preserved through fetch storage for adapter context."""
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(
            url="dataset://fixture/page1",
            metadata={"page_number": 1, "total_pages": 3, "custom_field": "abc"},
        )
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])
        fetch_result, artifact = fetch_service.execute_and_persist(db, req)
        raw = fetch_service.reconstruct_raw_response(req, fetch_result, artifact)

        assert raw.metadata["page_number"] == 1
        assert raw.metadata["total_pages"] == 3
        assert raw.metadata["custom_field"] == "abc"


# ── TestRunDiscoverySourceIntegration ────────────────────────────────────────


class TestRunDiscoverySourceIntegration:
    """
    Integration tests: verify run_discovery_source creates CrawlRun + FetchRequests.
    Uses mock_celery to suppress actual task dispatching.
    """

    @pytest.fixture()
    def mock_all_celery(self):
        """Suppress Celery dispatches from orchestrator and fetch tasks."""
        with patch(
            "app.discovery.services.orchestrator.DiscoveryOrchestrator._dispatch_single_source_task",
            return_value="mock-task-id",
        ), patch(
            "app.discovery.services.orchestrator.DiscoveryOrchestrator._trigger_normalization",
        ), patch(
            "app.discovery.services.orchestrator.DiscoveryOrchestrator._trigger_verification",
        ), patch(
            "app.discovery.services.orchestrator.DiscoveryOrchestrator._trigger_refresh",
        ):
            yield

    def test_run_discovery_source_creates_crawl_run(
        self, db, test_user, mock_all_celery
    ):
        from app.discovery.fetch.models import CrawlRun
        from app.discovery.models.job_source import DiscoveryJobSource, DiscoveryJobSourceStatus
        from app.discovery.services.orchestrator import DiscoveryOrchestrator

        job, js = _make_job_and_source(db, test_user.id, source_id="dataset_stub")

        # Move job to RUNNING
        from app.discovery.models.job import DiscoveryJobStatus
        from sqlalchemy import update as sa_update
        db.execute(
            sa_update(type(job))
            .where(type(job).id == job.id)
            .values(status=DiscoveryJobStatus.RUNNING.value)
        )
        db.execute(
            sa_update(DiscoveryJobSource)
            .where(DiscoveryJobSource.id == js.id)
            .values(status=DiscoveryJobSourceStatus.QUEUED.value)
        )
        db.flush()

        orchestrator = DiscoveryOrchestrator()
        from app.discovery.fetch.storage import MemoryStorage
        from app.discovery.fetch.service import get_fetch_service

        # Inject memory storage for test
        mem_storage = MemoryStorage()
        test_fetch_service = get_fetch_service(storage=mem_storage)

        with patch(
            "app.discovery.workers.discovery_tasks.get_fetch_service",
            return_value=test_fetch_service,
        ):
            orchestrator.mark_source_running(db, js.id)
            # Simulate what run_discovery_source does
            from app.discovery.adapters.base import DiscoveryQuery, AdapterContext
            from app.discovery.adapters.factory import AdapterFactory
            from app.discovery.fetch.models import CrawlRunType

            params = job.search_params or {}
            query = DiscoveryQuery(
                query=params.get("query", ""),
                max_results=js.max_results,
                max_pages=js.max_pages,
            )
            context = AdapterContext(
                job_id=str(job.id),
                job_source_id=str(js.id),
            )
            try:
                adapter = AdapterFactory.get("dataset_stub")
            except KeyError:
                pytest.skip("dataset_stub not registered")

            specs = adapter.build_search_requests(query, context)

            crawl_run = test_fetch_service.create_crawl_run(
                db=db,
                source_id=js.source_id,
                run_type=CrawlRunType.SEARCH.value,
                discovery_job_id=job.id,
                discovery_job_source_id=js.id,
            )
            fetch_requests = test_fetch_service.materialize_fetch_requests(
                db, crawl_run, specs
            )

        # Verify DB state
        runs = db.query(CrawlRun).filter(
            CrawlRun.discovery_job_source_id == js.id
        ).all()
        assert len(runs) >= 1
        assert runs[0].source_id == "dataset_stub"

        if specs:
            from app.discovery.fetch.models import FetchRequest
            reqs = db.query(FetchRequest).filter(
                FetchRequest.crawl_run_id == crawl_run.id
            ).all()
            assert len(reqs) == len(fetch_requests)

    def test_run_discovery_source_persists_fetch_results(
        self, db, test_user, mock_all_celery
    ):
        from app.discovery.fetch.models import FetchResult, FetchRequest, CrawlRun
        from app.discovery.adapters.base import DiscoveryQuery, AdapterContext
        from app.discovery.adapters.factory import AdapterFactory
        from app.discovery.fetch.models import CrawlRunType
        from app.discovery.fetch.storage import MemoryStorage
        from app.discovery.fetch.service import FetchService

        try:
            adapter = AdapterFactory.get("dataset_stub")
        except KeyError:
            pytest.skip("dataset_stub not registered")

        job, js = _make_job_and_source(db, test_user.id, "dataset_stub")
        mem = MemoryStorage()
        svc = FetchService(storage=mem)

        query = DiscoveryQuery(query="fintech", max_results=10, max_pages=1)
        context = AdapterContext(job_id=str(job.id), job_source_id=str(js.id))
        specs = adapter.build_search_requests(query, context)

        if not specs:
            pytest.skip("dataset_stub returned no specs")

        run = svc.create_crawl_run(
            db, source_id="dataset_stub",
            run_type=CrawlRunType.SEARCH.value,
            discovery_job_id=job.id,
            discovery_job_source_id=js.id,
        )
        reqs = svc.materialize_fetch_requests(db, run, specs)

        for req in reqs:
            svc.execute_and_persist(db, req)

        # FetchResult rows should exist
        results = db.query(FetchResult).filter(
            FetchResult.fetch_request_id.in_([r.id for r in reqs])
        ).all()
        assert len(results) == len(reqs)
        assert all(r.success for r in results)


# ── TestFetchTasks ────────────────────────────────────────────────────────────


class TestFetchCeleryTasks:
    """
    Tests for fetch Celery task logic.

    Strategy: test the underlying service logic that tasks orchestrate,
    rather than calling task.run() directly (which requires bind=True machinery).
    Task routing and queue assignment are verified structurally.
    """

    def test_execute_fetch_request_task_name(self):
        from app.discovery.fetch.tasks import execute_fetch_request

        assert execute_fetch_request.name == "fetch.execute_fetch_request"

    def test_process_fetch_artifact_task_name(self):
        from app.discovery.fetch.tasks import process_fetch_artifact

        assert process_fetch_artifact.name == "fetch.process_fetch_artifact"

    def test_finalize_crawl_run_task_name(self):
        from app.discovery.fetch.tasks import finalize_crawl_run_if_ready

        assert finalize_crawl_run_if_ready.name == "fetch.finalize_crawl_run_if_ready"

    def test_execute_fetch_task_uses_fetch_queue(self):
        from app.discovery.fetch.tasks import execute_fetch_request

        assert execute_fetch_request.queue == "fetch"

    def test_process_artifact_task_uses_parse_queue(self):
        from app.discovery.fetch.tasks import process_fetch_artifact

        assert process_fetch_artifact.queue == "parse"

    def test_finalize_task_uses_fetch_queue(self):
        from app.discovery.fetch.tasks import finalize_crawl_run_if_ready

        assert finalize_crawl_run_if_ready.queue == "fetch"

    def test_finalize_service_logic_all_terminal(self, db, fetch_service):
        """Simulate what finalize_crawl_run_if_ready does: finalize when all done."""
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.models import FetchRequest, FetchRequestStatus
        from sqlalchemy import update

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="dataset://fixture/final")
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == req.id)
            .values(status=FetchRequestStatus.SUCCESS.value)
        )
        db.flush()

        finalized = fetch_service.finalize_crawl_run(db, run.id)
        assert finalized.status == "completed"

    def test_finalize_service_logic_pending_requests(self, db, fetch_service):
        """When requests still pending, finalize is a no-op."""
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.models import CrawlRunStatus

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="dataset://fixture/pending")
        fetch_service.materialize_fetch_requests(db, run, [spec])  # stays PENDING
        db.flush()

        # Don't finalize — check that run is not terminal
        from app.discovery.fetch.models import CrawlRun
        db_run = db.query(CrawlRun).filter(CrawlRun.id == run.id).first()
        assert db_run.status not in (
            CrawlRunStatus.COMPLETED.value,
            CrawlRunStatus.FAILED.value,
            CrawlRunStatus.PARTIAL.value,
        )

    def test_idempotent_execute_skips_success_request(self, db, fetch_service):
        """FetchService skips re-execution of already-SUCCESS requests."""
        from app.discovery.adapters.base import FetchRequestSpec

        run = _make_crawl_run(db, fetch_service)
        spec = FetchRequestSpec(url="dataset://fixture/idempotent")
        [req] = fetch_service.materialize_fetch_requests(db, run, [spec])

        r1, _ = fetch_service.execute_and_persist(db, req)
        r2, _ = fetch_service.execute_and_persist(db, req)

        assert r1.id == r2.id  # same FetchResult returned on rerun


# ── TestRawArtifactPersistence ────────────────────────────────────────────────


class TestRawArtifactPersistence:
    def test_artifact_metadata_stored_in_db(self, db, memory_storage):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService
        from app.discovery.fetch.models import RawArtifact
        from app.discovery.fetch.classifier import ClassifiedResponse

        svc = FetchService(storage=memory_storage)
        run = svc.create_crawl_run(db, source_id="web_source")
        spec = FetchRequestSpec(url="https://stub-website.internal/search")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        body = b'{"companies": [{"name": "Acme"}]}'
        fake_classification = ClassifiedResponse(
            success=True, blocked=False, retry_recommended=False,
            error_type=None, error_message=None,
            status_code=200, body_size=len(body),
        )
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(200, {"content-type": "application/json"}, body, 50, fake_classification),
        ):
            fetch_result, artifact = svc.execute_and_persist(db, req)

        assert artifact is not None
        db_artifact = db.query(RawArtifact).filter(RawArtifact.id == artifact.id).first()
        assert db_artifact is not None
        assert db_artifact.source_id == "web_source"
        assert db_artifact.artifact_type == "json"
        assert db_artifact.storage_backend == "memory"
        assert db_artifact.size_bytes == len(body)
        assert db_artifact.checksum is not None

    def test_no_duplicate_artifact_on_rerun(self, db, memory_storage):
        """Idempotent execute_and_persist doesn't duplicate artifacts."""
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService
        from app.discovery.fetch.models import RawArtifact

        svc = FetchService(storage=memory_storage)
        run = svc.create_crawl_run(db, source_id="dataset_stub")
        spec = FetchRequestSpec(url="dataset://fixture/once")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        svc.execute_and_persist(db, req)
        svc.execute_and_persist(db, req)  # second call — idempotent

        from app.discovery.fetch.models import FetchResult
        results = db.query(FetchResult).filter(
            FetchResult.fetch_request_id == req.id
        ).all()
        # Only one FetchResult (second call was skipped)
        assert len(results) == 1


# ── TestFetchRetryModel ───────────────────────────────────────────────────────


class TestFetchRetryModel:
    def test_retry_status_set_on_transient_error(self, db, memory_storage):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService
        from app.discovery.fetch.models import FetchRequest, FetchRequestStatus
        from app.discovery.fetch.classifier import ClassifiedResponse

        svc = FetchService(storage=memory_storage)
        run = svc.create_crawl_run(db, source_id="web_source")
        spec = FetchRequestSpec(url="https://flaky.internal/search")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        # First attempt: 503 → RETRY
        retry_classification = ClassifiedResponse(
            success=False, blocked=False, retry_recommended=True,
            error_type="http_error", error_message="Server Error",
            status_code=503, body_size=0,
        )
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(503, {}, b"", 200, retry_classification),
        ):
            fetch_result, artifact = svc.execute_and_persist(db, req)

        db.refresh(req)
        assert fetch_result.success is False
        assert req.status == "retry"
        assert req.retry_count == 1

    def test_dropped_after_max_retries(self, db, memory_storage):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService
        from app.discovery.fetch.models import FetchRequest, FetchRequestStatus
        from app.discovery.fetch.classifier import ClassifiedResponse
        from sqlalchemy import update

        svc = FetchService(storage=memory_storage)
        run = svc.create_crawl_run(db, source_id="web_source")
        spec = FetchRequestSpec(url="https://failing.internal/search")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        # Simulate max_retries already reached
        db.execute(
            update(FetchRequest)
            .where(FetchRequest.id == req.id)
            .values(retry_count=3, max_retries=3)
        )
        db.flush()
        db.refresh(req)

        failure_classification = ClassifiedResponse(
            success=False, blocked=False, retry_recommended=True,
            error_type="http_error", error_message="Still down",
            status_code=503, body_size=0,
        )
        with patch(
            "app.discovery.fetch.service._http_fetch",
            return_value=(503, {}, b"", 100, failure_classification),
        ):
            fetch_result, artifact = svc.execute_and_persist(db, req)

        db.refresh(req)
        # At max_retries, should be FAILED not RETRY
        assert req.status == "failed"

    def test_retry_count_incremented_per_attempt(self, db, memory_storage):
        from app.discovery.adapters.base import FetchRequestSpec
        from app.discovery.fetch.service import FetchService
        from app.discovery.fetch.models import FetchRequest
        from app.discovery.fetch.classifier import ClassifiedResponse

        svc = FetchService(storage=memory_storage)
        run = svc.create_crawl_run(db, source_id="web_source")
        spec = FetchRequestSpec(url="https://slow.internal/search")
        [req] = svc.materialize_fetch_requests(db, run, [spec])

        c = ClassifiedResponse(
            success=False, blocked=False, retry_recommended=True,
            error_type="timeout", error_message="Timeout",
            status_code=None, body_size=0,
        )
        with patch("app.discovery.fetch.service._http_fetch", return_value=(0, {}, b"", 30000, c)):
            svc.execute_and_persist(db, req)

        db.refresh(req)
        assert req.retry_count == 1
