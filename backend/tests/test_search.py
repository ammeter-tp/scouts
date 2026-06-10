"""Tests for /search endpoints.

Celery tasks and Redis are mocked — no real workers run.
"""
import pytest
from unittest.mock import patch, MagicMock


SEARCH_PAYLOAD = {
    "query": "marketing agencies",
    "industry": "Marketing",
    "country": "Germany",
    "city": "Berlin",
}


class TestStartSearch:
    def test_returns_search_id_and_pending(self, client, auth_headers):
        with patch("app.services.search_service._redis") as mock_redis_fn, \
             patch("app.workers.search_tasks.search_job.delay"):
            mock_redis_fn.return_value = MagicMock(
                set=MagicMock(), delete=MagicMock()
            )
            resp = client.post("/search", json=SEARCH_PAYLOAD, headers=auth_headers)

        assert resp.status_code == 202
        data = resp.json()
        assert "search_id" in data
        assert data["status"] == "pending"
        assert len(data["search_id"]) == 36  # UUID format

    def test_requires_auth(self, client):
        resp = client.post("/search", json=SEARCH_PAYLOAD)
        assert resp.status_code == 403

    def test_missing_query_returns_422(self, client, auth_headers):
        """query field is required."""
        resp = client.post("/search", json={}, headers=auth_headers)
        assert resp.status_code == 422
        assert resp.json()["error"] == "validation_error"


class TestSearchResults:
    def _make_search_id(self, client, auth_headers, fake_redis) -> str:
        """Helper: POST /search and return the search_id."""
        fake_redis._store.clear()
        with patch("app.workers.search_tasks.search_job.delay"):
            resp = client.post("/search", json=SEARCH_PAYLOAD, headers=auth_headers)
        return resp.json()["search_id"]

    def test_get_results_pending(self, client, auth_headers, mock_redis_globally):
        search_id = self._make_search_id(client, auth_headers, mock_redis_globally)

        resp = client.get(f"/search/{search_id}/results", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["search_id"] == search_id
        assert data["status"] in ("pending", "running", "completed", "failed")
        assert "items" in data
        assert "total" in data

    def test_get_results_unknown_id(self, client, auth_headers):
        resp = client.get("/search/00000000-0000-0000-0000-000000000000/results",
                          headers=auth_headers)
        assert resp.status_code == 404
        assert resp.json()["error"] == "not_found"

    def test_get_results_requires_auth(self, client):
        resp = client.get("/search/some-id/results")
        assert resp.status_code == 403

    def test_results_structure(self, client, auth_headers, mock_redis_globally):
        search_id = self._make_search_id(client, auth_headers, mock_redis_globally)
        resp = client.get(f"/search/{search_id}/results", headers=auth_headers)
        data = resp.json()
        assert "search_id" in data
        assert "status" in data
        assert isinstance(data["items"], list)
        assert isinstance(data["total"], int)
