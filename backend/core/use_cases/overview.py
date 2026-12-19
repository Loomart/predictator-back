"""Everything the admin dashboard shows, in one call.

One request instead of ten matters when the API sleeps between visits, and joining
market titles here saves the browser from downloading every market.
"""
from __future__ import annotations

from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from backend.core.entities.models import JobRun, Market, MarketSnapshot, Order, Signal, utc_now_naive
from backend.core.use_cases.trading_metrics import positions_detail, trading_summary
from backend.frameworks.trading_state import is_trading_enabled


def _iso(value) -> str | None:
    return value.isoformat() if value is not None else None


def overview(session: Session, *, limit: int = 50) -> dict[str, Any]:
    limit = max(1, min(int(limit), 200))
    now = utc_now_naive()

    signals = list(session.scalars(select(Signal).order_by(Signal.created_at.desc()).limit(limit)))
    orders = list(session.scalars(select(Order).order_by(Order.created_at.desc()).limit(limit)))
    runs = list(session.scalars(select(JobRun).order_by(JobRun.started_at.desc()).limit(20)))
    positions = positions_detail(session)

    market_ids = {s.market_id for s in signals} | {o.market_id for o in orders} | {p["market_id"] for p in positions}
    titles: dict[int, str] = {}
    if market_ids:
        titles = {
            int(market_id): title
            for market_id, title in session.execute(select(Market.id, Market.title).where(Market.id.in_(market_ids)))
        }

    last_snapshot_at = session.scalar(select(func.max(MarketSnapshot.captured_at)))
    counts = {
        "markets": int(session.scalar(select(func.count()).select_from(Market)) or 0),
        "snapshots": int(session.scalar(select(func.count()).select_from(MarketSnapshot)) or 0),
        "signals": int(session.scalar(select(func.count()).select_from(Signal)) or 0),
        "orders": int(session.scalar(select(func.count()).select_from(Order)) or 0),
    }

    return {
        "generated_at": now.isoformat(),
        "trading_enabled": is_trading_enabled(session),
        "last_snapshot_at": _iso(last_snapshot_at),
        "last_snapshot_age_seconds": int((now - last_snapshot_at).total_seconds()) if last_snapshot_at else None,
        "counts": counts,
        "summary": trading_summary(session),
        "positions": [{**p, "market_title": titles.get(p["market_id"])} for p in positions],
        "signals": [
            {
                "id": int(s.id),
                "market_id": int(s.market_id),
                "market_title": titles.get(int(s.market_id)),
                "signal_type": s.signal_type,
                "status": s.status,
                "direction": s.direction,
                "confidence": s.confidence,
                "edge_estimate": s.edge_estimate,
                "reference_price": s.reference_price,
                "confirmation_score": s.confirmation_score,
                "is_executed": bool(s.is_executed),
                "created_at": _iso(s.created_at),
            }
            for s in signals
        ],
        "orders": [
            {
                "id": int(o.id),
                "market_id": int(o.market_id),
                "market_title": titles.get(int(o.market_id)),
                "signal_id": int(o.signal_id),
                "side": o.side,
                "quantity": float(o.quantity),
                "status": o.status,
                "created_at": _iso(o.created_at),
            }
            for o in orders
        ],
        "runs": [
            {
                "id": int(r.id),
                "job_type": r.job_type,
                "status": r.status,
                "started_at": _iso(r.started_at),
                "duration_seconds": float(r.duration_seconds),
                "error_message": r.error_message,
            }
            for r in runs
        ],
    }
