"""The trading switch lives in the database, so the API and scheduled runs share it."""
from datetime import timedelta

from backend.core.entities.models import AppSetting, JobRun, Market, MarketSnapshot, utc_now_naive
from backend.entrypoints.run_cleanup import cleanup
from backend.frameworks.db import SessionLocal
from backend.frameworks.trading_state import is_trading_enabled


def test_disable_from_api_is_seen_by_another_session(client, admin_headers):
    try:
        assert client.post("/admin/trading/disable", headers=admin_headers).json() == {"enabled": False}

        # A separate session, like a GitHub Actions run in another process.
        session = SessionLocal()
        try:
            assert session.get(AppSetting, "trading_enabled").value == "false"
            assert is_trading_enabled(session) is False
        finally:
            session.close()

        step = client.post("/admin/run-execution", headers=admin_headers).json()
        assert step["summary"]["trading_enabled"] == 0
    finally:
        assert client.post("/admin/trading/enable", headers=admin_headers).json() == {"enabled": True}

    session = SessionLocal()
    try:
        assert is_trading_enabled(session) is True
    finally:
        session.close()


def test_cleanup_deletes_only_old_snapshots_and_runs(client):
    session = SessionLocal()
    try:
        market = Market(external_id="cleanup-test", platform="mock", title="Cleanup test", status="open")
        session.add(market)
        session.flush()
        old = utc_now_naive() - timedelta(days=40)
        session.add_all(
            [
                MarketSnapshot(market_id=market.id, captured_at=old),
                MarketSnapshot(market_id=market.id, captured_at=utc_now_naive()),
                JobRun(job_type="pipeline", status="success", started_at=old, finished_at=old, duration_seconds=1.0),
            ]
        )
        session.commit()

        assert cleanup(session, retention_days=30, dry_run=True) == {"snapshots": 1, "job_runs": 1}
        assert cleanup(session, retention_days=30, dry_run=False) == {"snapshots": 1, "job_runs": 1}
        assert cleanup(session, retention_days=30, dry_run=True) == {"snapshots": 0, "job_runs": 0}
        remaining = session.query(MarketSnapshot).filter_by(market_id=market.id).count()
        assert remaining == 1
    finally:
        session.close()


def test_confirmation_window_comes_from_env(monkeypatch):
    from backend.core.use_cases.scanner import confirmation_window_from_env

    monkeypatch.delenv("CONFIRMATION_WINDOW_MINUTES", raising=False)
    assert confirmation_window_from_env() == 10
    monkeypatch.setenv("CONFIRMATION_WINDOW_MINUTES", "60")
    assert confirmation_window_from_env() == 60
    monkeypatch.setenv("CONFIRMATION_WINDOW_MINUTES", "nope")
    assert confirmation_window_from_env() == 10
