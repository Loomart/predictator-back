"""Did the signals get it right?

For every signal that named a direction, look at the market price some time later
(the horizon) and measure how far it moved *in the predicted direction*. A signal is:

- a "hit" when the price moved the predicted way at all;
- "profitable" when it moved by more than the spread at signal time, i.e. enough
  to pay for getting in and out. This is the number that matters.

Computed on the fly from signals and snapshots; nothing is stored.
"""
from __future__ import annotations

from bisect import bisect_left
from collections import defaultdict
from datetime import timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.core.entities.models import MarketSnapshot, Signal, utc_now_naive

MAX_SIGNALS = 5000


def _empty_bucket() -> dict[str, Any]:
    return {"signals": 0, "pending": 0, "evaluated": 0, "hits": 0, "profitable": 0, "_move": 0.0, "_net": 0.0}


def _finish(bucket: dict[str, Any]) -> dict[str, Any]:
    evaluated = bucket["evaluated"]
    move = bucket.pop("_move")
    net = bucket.pop("_net")
    bucket["hit_rate"] = round(bucket["hits"] / evaluated, 4) if evaluated else None
    bucket["profitable_rate"] = round(bucket["profitable"] / evaluated, 4) if evaluated else None
    bucket["avg_move"] = round(move / evaluated, 5) if evaluated else None
    bucket["avg_net_move"] = round(net / evaluated, 5) if evaluated else None
    bucket["total_net_move"] = round(net, 5)
    return bucket


def signal_performance(session: Session, *, days: int = 14, horizon_minutes: int = 60) -> dict[str, Any]:
    days = max(1, min(int(days), 90))
    horizon_minutes = max(5, min(int(horizon_minutes), 7 * 24 * 60))
    now = utc_now_naive()
    since = now - timedelta(days=days)
    horizon = timedelta(minutes=horizon_minutes)

    signals = list(
        session.scalars(
            select(Signal)
            .where(Signal.created_at >= since)
            .where(Signal.direction.in_(["UP", "DOWN"]))
            .where(Signal.reference_price.is_not(None))
            .order_by(Signal.created_at.desc())
            .limit(MAX_SIGNALS)
        )
    )

    series: dict[int, tuple[list, list]] = {}
    market_ids = {int(s.market_id) for s in signals}
    if market_ids:
        rows = session.execute(
            select(MarketSnapshot.market_id, MarketSnapshot.captured_at, MarketSnapshot.yes_price)
            .where(MarketSnapshot.market_id.in_(market_ids))
            .where(MarketSnapshot.captured_at >= since)
            .where(MarketSnapshot.yes_price.is_not(None))
            .order_by(MarketSnapshot.market_id, MarketSnapshot.captured_at)
        ).all()
        grouped: dict[int, tuple[list, list]] = defaultdict(lambda: ([], []))
        for market_id, captured_at, yes_price in rows:
            times, prices = grouped[int(market_id)]
            times.append(captured_at)
            prices.append(float(yes_price))
        series = dict(grouped)

    overall = _empty_bucket()
    by_type: dict[str, dict[str, Any]] = defaultdict(_empty_bucket)
    by_status: dict[str, dict[str, Any]] = defaultdict(_empty_bucket)

    for signal in signals:
        buckets = (overall, by_type[signal.signal_type], by_status[signal.status or "NONE"])
        for bucket in buckets:
            bucket["signals"] += 1

        target = signal.created_at + horizon
        times, prices = series.get(int(signal.market_id), ([], []))
        index = bisect_left(times, target)
        if index >= len(times):
            # No snapshot at or after the horizon yet (too recent, or the market stopped updating).
            for bucket in buckets:
                bucket["pending"] += 1
            continue

        sign = 1.0 if signal.direction == "UP" else -1.0
        move = (prices[index] - float(signal.reference_price)) * sign
        net = move - float(signal.reference_spread or 0.0)
        for bucket in buckets:
            bucket["evaluated"] += 1
            bucket["hits"] += 1 if move > 0 else 0
            bucket["profitable"] += 1 if net > 0 else 0
            bucket["_move"] += move
            bucket["_net"] += net

    def _table(source: dict[str, dict[str, Any]], key: str) -> list[dict[str, Any]]:
        return [
            {key: name, **_finish(bucket)}
            for name, bucket in sorted(source.items(), key=lambda item: -item[1]["signals"])
        ]

    return {
        "days": days,
        "horizon_minutes": horizon_minutes,
        "generated_at": now.isoformat(),
        "overall": _finish(overall),
        "by_signal_type": _table(by_type, "signal_type"),
        "by_status": _table(by_status, "status"),
    }
