"""The scanner looks at markets with the freshest data first, not the oldest rows."""
from datetime import timedelta

from backend.core.entities.models import Market, MarketSnapshot, utc_now_naive
from backend.core.use_cases import scanner
from backend.frameworks.db import SessionLocal


def test_scanner_prefers_markets_with_recent_snapshots(client, monkeypatch):
    session = SessionLocal()
    try:
        stale = Market(external_id="sel-stale", platform="mock", title="Stale", status="open")
        empty = Market(external_id="sel-empty", platform="mock", title="Empty", status="open")
        fresh = Market(external_id="sel-fresh", platform="mock", title="Fresh", status="open")
        session.add_all([stale, empty, fresh])
        session.flush()
        session.add(MarketSnapshot(market_id=stale.id, yes_price=0.5, captured_at=utc_now_naive() - timedelta(days=3)))
        session.add(MarketSnapshot(market_id=fresh.id, yes_price=0.5, captured_at=utc_now_naive()))
        session.commit()

        seen = []
        real = scanner.get_recent_snapshots

        def spy(db, market_id, limit=scanner.DEFAULT_WINDOW_SIZE):
            seen.append(market_id)
            return real(db, market_id, limit=limit)

        monkeypatch.setattr(scanner, "get_recent_snapshots", spy)
        scanner.run_market_scanner(
            session,
            market_limit=3,
            external_id_allowlist={"sel-stale", "sel-empty", "sel-fresh"},
        )
        assert seen == [fresh.id, stale.id, empty.id]
    finally:
        session.close()
