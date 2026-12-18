"""Replay runs the whole strategy over historical snapshots in an in-memory database."""
from datetime import datetime, timedelta

from backend.replay.replay_engine import ReplayEngine
from backend.replay.replay_models import HistoricalSnapshot, ReplayConfig


def _snapshots():
    start = datetime(2026, 5, 1, 12, 0, 0)
    rows = []
    for step in range(15):
        for idx, drift in enumerate((0.01, -0.008, 0.0)):
            price = min(0.95, max(0.05, 0.4 + drift * step))
            rows.append(
                HistoricalSnapshot(
                    external_id=f"replay-{idx}",
                    title=f"Replay market {idx}",
                    platform="mock",
                    status="active",
                    yes_price=price,
                    no_price=round(1 - price, 4),
                    spread=0.02,
                    volume_24h=50_000.0,
                    liquidity=80_000.0,
                    best_bid=price - 0.01,
                    best_ask=price + 0.01,
                    captured_at=start + timedelta(minutes=10 * step),
                )
            )
    return rows


def test_replay_runs_every_step_with_frozen_time():
    result = ReplayEngine(config=ReplayConfig(scanner_window_size=5)).run(_snapshots())
    steps = result.steps
    assert len(steps) == 45  # one step per snapshot
    assert all(step.snapshots_applied == 1 for step in steps)
    # Time is frozen at each snapshot, so steps come out in snapshot order.
    assert [s.captured_at for s in steps] == sorted(s.captured_at for s in steps)


def test_replay_restores_datetime_after_run():
    # A replay freezes the clock; afterwards the live scanner must see real time again.
    import backend.core.use_cases.scanner as scanner

    before = scanner.datetime
    ReplayEngine(config=ReplayConfig(scanner_window_size=5)).run(_snapshots()[:6])
    assert scanner.datetime is before
