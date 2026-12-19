"""Signal performance: was the predicted direction right, and did it beat the spread?"""
from datetime import timedelta

from backend.core.entities.models import Market, MarketSnapshot, Signal, utc_now_naive
from backend.core.use_cases.signal_performance import signal_performance
from backend.frameworks.db import SessionLocal


def _signal(market, created, **kwargs):
    defaults = dict(
        market_id=market.id, signal_type="WATCH", strategy_name="t", status="EXPIRED",
        reference_price=0.50, reference_spread=0.02, created_at=created,
    )
    return Signal(**{**defaults, **kwargs})


def test_hits_profit_and_pending(client, admin_headers):
    session = SessionLocal()
    try:
        market = Market(external_id="perf-test", platform="mock", title="Perf", status="open")
        session.add(market)
        session.flush()
        start = utc_now_naive() - timedelta(hours=5)
        for minutes, price in ((0, 0.50), (30, 0.51), (60, 0.55), (120, 0.53)):
            session.add(MarketSnapshot(market_id=market.id, yes_price=price, captured_at=start + timedelta(minutes=minutes)))
        session.add_all(
            [
                # UP from 0.50, at +60 min price is 0.55: +0.05, net +0.03 -> hit and profitable
                _signal(market, start, direction="UP", signal_type="PERF_A"),
                # DOWN from 0.50: -0.05 -> miss
                _signal(market, start, direction="DOWN", signal_type="PERF_A"),
                # UP from 0.54 at +60: 0.55 -> +0.01, below the 0.02 spread: hit, not profitable
                _signal(market, start, direction="UP", signal_type="PERF_B", reference_price=0.54),
                # Too recent: no snapshot an hour later yet
                _signal(market, utc_now_naive(), direction="UP", signal_type="PERF_B"),
            ]
        )
        session.commit()

        result = signal_performance(session, days=1, horizon_minutes=60)
        rows = {row["signal_type"]: row for row in result["by_signal_type"]}
        a, b = rows["PERF_A"], rows["PERF_B"]
        assert (a["signals"], a["evaluated"], a["hits"], a["profitable"], a["pending"]) == (2, 2, 1, 1, 0)
        assert a["hit_rate"] == 0.5
        assert a["avg_move"] == 0.0  # +0.05 and -0.05
        assert a["avg_net_move"] == -0.02
        assert (b["signals"], b["evaluated"], b["hits"], b["profitable"], b["pending"]) == (2, 1, 1, 0, 1)
    finally:
        session.close()

    response = client.get("/admin/performance?days=1&horizon_minutes=60", headers=admin_headers)
    assert response.status_code == 200
    assert response.json()["overall"]["evaluated"] >= 3
    assert client.get("/admin/performance").status_code == 401
