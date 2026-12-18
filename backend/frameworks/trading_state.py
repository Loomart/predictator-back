"""Trading on/off switch.

Three layers, all must say "on" for orders to be placed:
- TRADING_ENABLED env var (default true), a hard kill switch per deploy;
- an in-process flag (used by replay, which runs on its own throwaway database);
- the "trading_enabled" row in app_settings when a database session is given.
  This is the one the admin panel flips, so the API and the scheduled pipeline
  runs (separate processes) see the same switch, and it survives restarts.
"""
from __future__ import annotations

import os

from sqlalchemy.orm import Session

from backend.core.entities.models import AppSetting

_SETTING_KEY = "trading_enabled"
_enabled = True


def _env_default_enabled() -> bool:
    value = str(os.getenv("TRADING_ENABLED", "true")).strip().lower()
    return value in {"1", "true", "yes", "on"}


def _stored_enabled(session: Session) -> bool:
    row = session.get(AppSetting, _SETTING_KEY)
    return row is None or row.value != "false"


def _store(session: Session, enabled: bool) -> None:
    row = session.get(AppSetting, _SETTING_KEY)
    value = "true" if enabled else "false"
    if row is None:
        session.add(AppSetting(key=_SETTING_KEY, value=value))
    else:
        row.value = value
    session.commit()


def is_trading_enabled(session: Session | None = None) -> bool:
    if not (_enabled and _env_default_enabled()):
        return False
    return True if session is None else _stored_enabled(session)


def enable_trading(session: Session | None = None) -> None:
    global _enabled
    _enabled = True
    if session is not None:
        _store(session, True)


def disable_trading(session: Session | None = None) -> None:
    global _enabled
    if session is not None:
        # Persisted switch only: the process flag stays on so a later "enable" from
        # another process (or after a restart) is not masked by stale memory.
        _store(session, False)
    else:
        _enabled = False
