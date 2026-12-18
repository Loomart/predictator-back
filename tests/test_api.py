"""End-to-end smoke tests of the HTTP API with mock data and paper trading."""


def test_root_and_health(client, admin_headers):
    assert client.get("/").status_code == 200
    health = client.get("/health", headers=admin_headers)
    assert health.status_code == 200, health.text


def test_admin_requires_key(client):
    assert client.get("/admin/trading/status").status_code == 401
    wrong = client.get("/admin/trading/status", headers={"X-Admin-API-Key": "nope"})
    assert wrong.status_code in (401, 403)


def test_admin_with_key(client, admin_headers):
    response = client.get("/admin/trading/status", headers=admin_headers)
    assert response.status_code == 200
    assert "enabled" in response.json()


def test_full_pipeline_with_mock_data(client, admin_headers):
    sync = client.post("/admin/run-sync", headers=admin_headers)
    assert sync.status_code == 200, sync.text
    markets = client.get("/markets", headers=admin_headers)
    assert markets.status_code == 200
    assert len(markets.json()) > 0

    market_id = markets.json()[0]["id"]
    detail = client.get(f"/markets/{market_id}", headers=admin_headers)
    assert detail.status_code == 200

    for path in ("/admin/run-scanner", "/admin/run-confirmations", "/admin/run-execution"):
        response = client.post(path, headers=admin_headers)
        assert response.status_code == 200, f"{path}: {response.text}"

    pipeline = client.post("/admin/run-pipeline", headers=admin_headers)
    assert pipeline.status_code == 200, pipeline.text
    step = client.post("/admin/run-trading-step", headers=admin_headers)
    assert step.status_code == 200, step.text


def test_read_endpoints(client, admin_headers):
    for path in ("/snapshots", "/signals", "/orders", "/fills", "/positions"):
        assert client.get(path, headers=admin_headers).status_code == 200, path
    for path in (
        "/admin/trading/summary",
        "/admin/metrics",
        "/admin/runtime-switches",
        "/admin/trading/positions",
        "/admin/execution/status",
        "/admin/execution/health",
        "/admin/execution/circuit-breaker",
        "/admin/runs",
        "/admin/scheduler/status",
    ):
        response = client.get(path, headers=admin_headers)
        assert response.status_code == 200, f"{path}: {response.text}"


def test_reconcile_and_recover(client, admin_headers):
    for path in ("/admin/trading/reconcile", "/admin/trading/recover", "/admin/execution/circuit-breaker/reset"):
        response = client.post(path, headers=admin_headers)
        assert response.status_code == 200, f"{path}: {response.text}"
