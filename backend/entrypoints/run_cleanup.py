#!/usr/bin/env python
"""Delete market snapshots and job runs older than the retention window.

Keeps the free database small. Signals, orders, fills and positions are never
touched (orders point at signals). Run from the repo root:

    python -m backend.entrypoints.run_cleanup

SNAPSHOT_RETENTION_DAYS (default 30) sets the window; SNAPSHOT_CLEANUP_DRY_RUN=true only counts.
"""
from __future__ import annotations

import os
import sys
from datetime import timedelta

from sqlalchemy import delete, func, select

from backend.core.entities.models import JobRun, MarketSnapshot, utc_now_naive
from backend.frameworks.db import SessionLocal


def cleanup(session, *, retention_days: int, dry_run: bool) -> dict[str, int]:
    cutoff = utc_now_naive() - timedelta(days=retention_days)
    counts = {}
    for name, model, column in (
        ("snapshots", MarketSnapshot, MarketSnapshot.captured_at),
        ("job_runs", JobRun, JobRun.started_at),
    ):
        if dry_run:
            counts[name] = int(session.scalar(select(func.count()).select_from(model).where(column < cutoff)) or 0)
        else:
            counts[name] = int(session.execute(delete(model).where(column < cutoff)).rowcount or 0)
    if not dry_run:
        session.commit()
    return counts


def main() -> int:
    retention_days = max(1, int(os.getenv("SNAPSHOT_RETENTION_DAYS", "30")))
    dry_run = os.getenv("SNAPSHOT_CLEANUP_DRY_RUN", "false").strip().lower() in {"1", "true", "yes", "on"}
    session = SessionLocal()
    try:
        counts = cleanup(session, retention_days=retention_days, dry_run=dry_run)
        verb = "would delete" if dry_run else "deleted"
        print(f"[CLEANUP] retention={retention_days}d {verb}: {counts}")
        return 0
    except Exception as exc:
        session.rollback()
        print(f"[CLEANUP FAILED] {exc.__class__.__name__}: {exc}")
        return 1
    finally:
        session.close()


if __name__ == "__main__":
    sys.exit(main())
