"""Tests for /export endpoints.

Celery export_job is mocked — no files are actually written.
"""
import pytest
from unittest.mock import patch, MagicMock

from tests.conftest import TestingSessionLocal
from app.models.company import Company


def _seed_company(name="Export Corp", domain_suffix="exportcorp") -> int:
    """Insert a company into the test DB and return its id."""
    db = TestingSessionLocal()
    domain = f"{domain_suffix}.test"
    existing = db.query(Company).filter(Company.domain == domain).first()
    if existing:
        cid = existing.id
    else:
        c = Company(name=name, domain=domain, status="new")
        db.add(c)
        db.commit()
        cid = c.id
    db.close()
    return cid


class TestExportValidation:
    def test_both_fields_returns_422(self, client, auth_headers):
        resp = client.post(
            "/export",
            json={"format": "csv", "list_id": 1, "company_ids": [1]},
            headers=auth_headers,
        )
        assert resp.status_code == 422
        assert resp.json()["error"] == "validation_error"

    def test_neither_field_returns_422(self, client, auth_headers):
        resp = client.post(
            "/export",
            json={"format": "csv"},
            headers=auth_headers,
        )
        assert resp.status_code == 422

    def test_invalid_format_returns_422(self, client, auth_headers):
        cid = _seed_company()
        resp = client.post(
            "/export",
            json={"format": "pdf", "company_ids": [cid]},
            headers=auth_headers,
        )
        assert resp.status_code == 422

    def test_requires_auth(self, client):
        resp = client.post(
            "/export",
            json={"format": "csv", "company_ids": [1]},
        )
        assert resp.status_code == 403


class TestExportCreate:
    def test_csv_by_company_ids(self, client, auth_headers):
        cid = _seed_company(name="CSV Corp", domain_suffix="csvcorp")
        with patch("app.workers.export_tasks.export_job.delay"):
            resp = client.post(
                "/export",
                json={"format": "csv", "company_ids": [cid]},
                headers=auth_headers,
            )
        assert resp.status_code == 202
        data = resp.json()
        assert "id" in data
        assert data["status"] == "pending"
        assert data["download_url"] is None  # not ready yet

    def test_xlsx_by_company_ids(self, client, auth_headers):
        cid = _seed_company(name="XLSX Corp", domain_suffix="xlsxcorp")
        with patch("app.workers.export_tasks.export_job.delay"):
            resp = client.post(
                "/export",
                json={"format": "xlsx", "company_ids": [cid]},
                headers=auth_headers,
            )
        assert resp.status_code == 202
        assert resp.json()["status"] == "pending"

    def test_by_list_id(self, client, auth_headers):
        with patch("app.workers.export_tasks.export_job.delay"):
            resp = client.post(
                "/export",
                json={"format": "csv", "list_id": 999},
                headers=auth_headers,
            )
        assert resp.status_code == 202


class TestExportStatus:
    def test_get_own_export(self, client, auth_headers):
        cid = _seed_company(name="Status Corp", domain_suffix="statuscorp")
        with patch("app.workers.export_tasks.export_job.delay"):
            create_resp = client.post(
                "/export",
                json={"format": "csv", "company_ids": [cid]},
                headers=auth_headers,
            )
        export_id = create_resp.json()["id"]

        resp = client.get(f"/export/{export_id}", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["id"] == export_id
        assert data["status"] in ("pending", "running", "completed", "failed")
        assert "download_url" in data
        assert "created_at" in data
        assert "file_path" not in data  # internal field must not leak

    def test_get_nonexistent_export(self, client, auth_headers):
        resp = client.get("/export/999999", headers=auth_headers)
        assert resp.status_code == 404
        assert resp.json()["error"] == "not_found"

    def test_download_not_ready(self, client, auth_headers):
        cid = _seed_company(name="Download Corp", domain_suffix="downloadcorp")
        with patch("app.workers.export_tasks.export_job.delay"):
            create_resp = client.post(
                "/export",
                json={"format": "csv", "company_ids": [cid]},
                headers=auth_headers,
            )
        export_id = create_resp.json()["id"]

        resp = client.get(f"/export/{export_id}/download", headers=auth_headers)
        assert resp.status_code == 409
        assert resp.json()["error"] == "conflict"

    def test_isolation_other_user_cannot_access(self, client, auth_headers):
        """A second user must not see the first user's export."""
        cid = _seed_company(name="Isolated Corp", domain_suffix="isolatedcorp")
        with patch("app.workers.export_tasks.export_job.delay"):
            create_resp = client.post(
                "/export",
                json={"format": "csv", "company_ids": [cid]},
                headers=auth_headers,
            )
        export_id = create_resp.json()["id"]

        # Register a second user
        client.post(
            "/auth/register",
            json={"email": "user2export@example.com", "password": "secret123"},
        )
        login2 = client.post(
            "/auth/login",
            json={"email": "user2export@example.com", "password": "secret123"},
        )
        h2 = {"Authorization": f"Bearer {login2.json()['access_token']}"}

        resp = client.get(f"/export/{export_id}", headers=h2)
        assert resp.status_code == 404
