"""
Test configuration.

Environment variables MUST be set before any app module is imported,
because pydantic-settings reads them at class construction time.
"""
import os

# ── override settings before any app import ───────────────────────
os.environ.setdefault("DATABASE_URL", "sqlite:///./test_scouts.db")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest")
os.environ.setdefault("OLLAMA_URL", "http://localhost:11434")

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from unittest.mock import MagicMock, patch

# ── test database ─────────────────────────────────────────────────
TEST_DB_URL = "sqlite:///./test_scouts.db"

engine = create_engine(TEST_DB_URL, connect_args={"check_same_thread": False})
TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture(scope="session", autouse=True)
def create_tables():
    """Create all tables once per test session, drop them at the end."""
    import app.db.all_models  # noqa: F401 — register models
    from app.db.base import Base
    Base.metadata.create_all(bind=engine)
    yield
    Base.metadata.drop_all(bind=engine)
    import os as _os
    try:
        _os.remove("./test_scouts.db")
    except FileNotFoundError:
        pass


# ── dependency override ───────────────────────────────────────────

def override_get_db():
    db = TestingSessionLocal()
    try:
        yield db
    finally:
        db.close()


# ── mock Redis globally (used by search + analysis services) ──────

class FakeRedis:
    """In-memory Redis stub for tests."""
    def __init__(self):
        self._store: dict = {}

    def set(self, key, value, ex=None):
        self._store[key] = value

    def get(self, key):
        return self._store.get(key)

    def delete(self, *keys):
        for k in keys:
            self._store.pop(k, None)

    def ping(self):
        return True


_fake_redis = FakeRedis()


@pytest.fixture(scope="session", autouse=True)
def mock_redis_globally():
    """Patch redis.from_url everywhere to return the shared FakeRedis."""
    with patch("redis.from_url", return_value=_fake_redis):
        with patch("app.services.search_service._redis", return_value=_fake_redis):
            with patch("app.services.analysis_service._redis", return_value=_fake_redis):
                yield _fake_redis


# ── app + client ──────────────────────────────────────────────────

@pytest.fixture(scope="session")
def app_instance(create_tables, mock_redis_globally):
    from app.db.session import get_db
    from app.main import app

    app.dependency_overrides[get_db] = override_get_db

    # Disable rate limiting in tests
    app.state.limiter._enabled = False

    return app


@pytest.fixture(scope="session")
def client(app_instance):
    with TestClient(app_instance, raise_server_exceptions=True) as c:
        yield c


# ── auth helpers ──────────────────────────────────────────────────

@pytest.fixture(scope="session")
def registered_user(client):
    """Register a test user once and return credentials."""
    email = "testuser@example.com"
    password = "testpass123"
    resp = client.post(
        "/auth/register",
        json={"email": email, "password": password},
    )
    # 201 = registered, 400 = already exists (idempotent)
    assert resp.status_code in (201, 400)
    return {"email": email, "password": password}


@pytest.fixture(scope="session")
def auth_headers(client, registered_user):
    """Return Authorization headers for the test user."""
    resp = client.post("/auth/login", json=registered_user)
    assert resp.status_code == 200
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}
