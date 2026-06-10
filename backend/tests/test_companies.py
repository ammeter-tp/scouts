"""Tests for /companies endpoints."""
import pytest


class TestCompaniesAuth:
    def test_list_without_token(self, client):
        resp = client.get("/companies")
        assert resp.status_code == 403
        assert resp.json()["error"] == "forbidden"

    def test_detail_without_token(self, client):
        resp = client.get("/companies/1")
        assert resp.status_code == 403


class TestCompaniesList:
    def test_list_returns_200(self, client, auth_headers):
        resp = client.get("/companies", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert "items" in data
        assert "total" in data
        assert "page" in data
        assert "limit" in data

    def test_list_pagination_defaults(self, client, auth_headers):
        resp = client.get("/companies", headers=auth_headers)
        data = resp.json()
        assert data["page"] == 1
        assert data["limit"] == 20

    def test_list_pagination_params(self, client, auth_headers):
        resp = client.get("/companies?page=1&limit=5", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["limit"] == 5
        assert len(data["items"]) <= 5

    def test_list_invalid_limit(self, client, auth_headers):
        resp = client.get("/companies?limit=999", headers=auth_headers)
        assert resp.status_code == 422

    def test_list_sort_by_name(self, client, auth_headers):
        resp = client.get("/companies?sort_by=name", headers=auth_headers)
        assert resp.status_code == 200

    def test_list_sort_by_score(self, client, auth_headers):
        resp = client.get("/companies?sort_by=score", headers=auth_headers)
        assert resp.status_code == 200

    def test_list_filter_industry(self, client, auth_headers):
        resp = client.get("/companies?industry=Technology", headers=auth_headers)
        assert resp.status_code == 200

    def test_list_score_min_filter(self, client, auth_headers):
        resp = client.get("/companies?score_min=50", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        for item in data["items"]:
            assert item["score"] is None or item["score"] >= 50


class TestCompanyDetail:
    def test_nonexistent_returns_404(self, client, auth_headers):
        resp = client.get("/companies/999999", headers=auth_headers)
        assert resp.status_code == 404
        data = resp.json()
        assert data["error"] == "not_found"

    def test_detail_with_seeded_company(self, client, auth_headers):
        """Create a company directly in the test DB and fetch it."""
        from tests.conftest import TestingSessionLocal
        from app.models.company import Company

        db = TestingSessionLocal()
        company = Company(
            name="Test Corp",
            domain="testcorp.test",
            website="https://testcorp.test",
            industry="Technology",
            country="US",
            city="NY",
            status="new",
        )
        db.add(company)
        db.commit()
        cid = company.id
        db.close()

        resp = client.get(f"/companies/{cid}", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["id"] == cid
        assert data["name"] == "Test Corp"
        assert data["domain"] == "testcorp.test"
        assert "contacts" in data
        assert "signals" in data

    def test_detail_structure(self, client, auth_headers):
        """GET /companies/{id} for existing company has required fields."""
        from tests.conftest import TestingSessionLocal
        from app.models.company import Company

        db = TestingSessionLocal()
        company = Company(name="Struct Corp", domain="structcorp.test", status="new")
        db.add(company)
        db.commit()
        cid = company.id
        db.close()

        resp = client.get(f"/companies/{cid}", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        for field in ("id", "name", "domain", "contacts", "signals", "score"):
            assert field in data
