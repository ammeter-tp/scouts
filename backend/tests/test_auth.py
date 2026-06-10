"""Tests for /auth endpoints."""
import pytest


class TestRegister:
    def test_register_success(self, client):
        resp = client.post(
            "/auth/register",
            json={"email": "newuser@example.com", "password": "secret123"},
        )
        assert resp.status_code == 201
        data = resp.json()
        assert "id" in data
        assert data["email"] == "newuser@example.com"

    def test_register_duplicate_email(self, client):
        payload = {"email": "duplicate@example.com", "password": "secret123"}
        r1 = client.post("/auth/register", json=payload)
        assert r1.status_code == 201
        resp = client.post("/auth/register", json=payload)
        assert resp.status_code == 400
        assert resp.json()["error"] == "bad_request"

    def test_register_short_password(self, client):
        resp = client.post(
            "/auth/register",
            json={"email": "shortpass@example.com", "password": "abc"},
        )
        assert resp.status_code == 422
        assert resp.json()["error"] == "validation_error"

    def test_register_invalid_email(self, client):
        resp = client.post(
            "/auth/register",
            json={"email": "not-an-email", "password": "secret123"},
        )
        assert resp.status_code == 422

    def test_register_missing_fields(self, client):
        resp = client.post("/auth/register", json={})
        assert resp.status_code == 422


class TestLogin:
    def test_login_success(self, client, registered_user):
        resp = client.post("/auth/login", json=registered_user)
        assert resp.status_code == 200
        data = resp.json()
        assert "access_token" in data
        assert "refresh_token" in data
        assert data["token_type"] == "bearer"

    def test_login_wrong_password(self, client, registered_user):
        resp = client.post(
            "/auth/login",
            json={"email": registered_user["email"], "password": "wrong"},
        )
        assert resp.status_code == 401
        assert resp.json()["error"] == "unauthorized"

    def test_login_unknown_email(self, client):
        resp = client.post(
            "/auth/login",
            json={"email": "nobody@example.com", "password": "secret123"},
        )
        assert resp.status_code == 401

    def test_login_missing_fields(self, client):
        resp = client.post("/auth/login", json={"email": "x@y.com"})
        assert resp.status_code == 422


class TestRefresh:
    def test_refresh_success(self, client, registered_user):
        login = client.post("/auth/login", json=registered_user).json()
        resp = client.post(
            "/auth/refresh",
            json={"refresh_token": login["refresh_token"]},
        )
        assert resp.status_code == 200
        assert "access_token" in resp.json()

    def test_refresh_invalid_token(self, client):
        resp = client.post(
            "/auth/refresh",
            json={"refresh_token": "not.a.real.token"},
        )
        assert resp.status_code == 401


class TestCurrentUser:
    def test_me_authenticated(self, client, auth_headers, registered_user):
        resp = client.get("/users/me", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["email"] == registered_user["email"]

    def test_me_unauthenticated(self, client):
        resp = client.get("/users/me")
        assert resp.status_code == 403
