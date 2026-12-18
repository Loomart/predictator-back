"""Admin access: the API key for scripts, or the Supabase session of an admin for the web."""
import pytest
import requests

from backend.frameworks import admin_auth

ADMIN_TOKEN = "token-of-an-admin"
USER_TOKEN = "token-of-a-normal-user"


class _FakeResponse:
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


@pytest.fixture
def supabase(monkeypatch):
    """Stand-in for Supabase's is_admin() RPC. Records every call."""
    calls = []

    def fake_post(url, headers, json, timeout):
        calls.append({"url": url, "headers": headers})
        token = headers["Authorization"].removeprefix("Bearer ")
        if token == ADMIN_TOKEN:
            return _FakeResponse(200, True)
        if token == USER_TOKEN:
            return _FakeResponse(200, False)
        return _FakeResponse(401, {"message": "JWT expired"})

    admin_auth.clear_cache()
    monkeypatch.setattr(admin_auth.requests, "post", fake_post)
    yield calls
    admin_auth.clear_cache()


def _bearer(token):
    return {"Authorization": f"Bearer {token}"}


def test_admin_session_is_let_in(client, supabase):
    response = client.get("/admin/trading/status", headers=_bearer(ADMIN_TOKEN))
    assert response.status_code == 200
    call = supabase[0]
    assert call["url"] == "https://example.supabase.co/rest/v1/rpc/is_admin"
    assert call["headers"]["apikey"] == "test-anon-key"


def test_normal_user_session_is_refused(client, supabase):
    assert client.get("/admin/trading/status", headers=_bearer(USER_TOKEN)).status_code == 403


def test_expired_or_fake_session_is_refused(client, supabase):
    assert client.get("/admin/trading/status", headers=_bearer("garbage")).status_code == 403


def test_no_credentials_is_refused(client, supabase):
    assert client.get("/admin/trading/status").status_code == 401
    assert supabase == []


def test_api_key_still_works_for_scripts(client, supabase, admin_headers):
    assert client.get("/admin/trading/status", headers=admin_headers).status_code == 200
    assert supabase == []


def test_admin_answer_is_cached(client, supabase):
    for _ in range(3):
        assert client.get("/admin/trading/status", headers=_bearer(ADMIN_TOKEN)).status_code == 200
    assert len(supabase) == 1


def test_supabase_unreachable_refuses_and_is_not_cached(client, monkeypatch):
    admin_auth.clear_cache()

    def down(*args, **kwargs):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(admin_auth.requests, "post", down)
    assert client.get("/admin/trading/status", headers=_bearer(ADMIN_TOKEN)).status_code == 403
    assert admin_auth._cache == {}


def test_only_the_liveness_probe_is_public(client, supabase):
    assert client.get("/").status_code == 200
    for path in ("/markets", "/orders", "/positions", "/signals", "/health", "/metrics", "/docs", "/openapi.json"):
        assert client.get(path).status_code == 401, path


def test_reads_work_with_an_admin_session(client, supabase):
    assert client.get("/markets", headers=_bearer(ADMIN_TOKEN)).status_code == 200
    assert client.get("/markets", headers=_bearer(USER_TOKEN)).status_code == 403


def test_cors_allows_configured_origin_even_on_refusal(client, supabase):
    origin = "https://luis-figueira.net"
    preflight = client.options(
        "/admin/trading/status",
        headers={
            "Origin": origin,
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "authorization",
        },
    )
    assert preflight.status_code == 200
    assert preflight.headers["access-control-allow-origin"] == origin

    refused = client.get("/admin/trading/status", headers={"Origin": origin})
    assert refused.status_code == 401
    assert refused.headers["access-control-allow-origin"] == origin


def test_cors_rejects_other_origins(client):
    response = client.get("/", headers={"Origin": "https://evil.example"})
    assert "access-control-allow-origin" not in response.headers


def test_not_configured_at_all_is_503(monkeypatch):
    for name in ("ADMIN_API_KEY", "SUPABASE_URL", "SUPABASE_ANON_KEY"):
        monkeypatch.delenv(name, raising=False)
    assert admin_auth.check_admin_request({}) == (503, "Admin auth not configured")
