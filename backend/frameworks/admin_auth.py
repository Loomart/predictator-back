"""Who may call the API (every route except the liveness probe "/").

Two ways in, either is enough:

1. A Supabase session of an admin (header ``Authorization: Bearer <access token>``).
   Used by the admin tab in LuisFigueira. The backend asks Supabase itself whether
   that session belongs to an admin by calling the ``public.is_admin()`` RPC with the
   user's token, so an invalid or expired token, or a non-admin user, is refused.
   Needs ``SUPABASE_URL`` and ``SUPABASE_ANON_KEY``.
2. The static API key (header ``X-Admin-API-Key`` by default, ``ADMIN_API_KEY``).
   For scripts and cron jobs only: never put it in a browser.
"""
from __future__ import annotations

import hashlib
import hmac
import logging
import os
import re
import threading
import time
from dataclasses import dataclass

import requests

logger = logging.getLogger("backend.admin_auth")

_TRUE = {"1", "true", "yes", "on"}
_CACHE_TTL_SECONDS = 60.0
_CACHE_MAX_ENTRIES = 256
_cache: dict[str, tuple[float, bool]] = {}
_cache_lock = threading.Lock()

# Supabase is only asked about tokens that look like a JWT (three base64url parts, bounded size),
# and at most this many times a minute for tokens not seen before: a flood of made-up tokens
# can neither tie up the worker threads nor turn this API into a Supabase request cannon.
_MAX_TOKEN_LENGTH = 4096
_MAX_UNCACHED_CHECKS_PER_MINUTE = 60
_JWT_SHAPE = re.compile(r"^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*$")
_check_times: list[float] = []


@dataclass(frozen=True)
class AdminAuthConfig:
    api_key: str | None
    api_key_header: str
    allow_unauth: bool
    require_auth: bool
    supabase_url: str | None
    supabase_anon_key: str | None
    supabase_timeout: float

    @property
    def supabase_enabled(self) -> bool:
        return bool(self.supabase_url and self.supabase_anon_key)


def load_config() -> AdminAuthConfig:
    supabase_url = (os.getenv("SUPABASE_URL") or "").strip().rstrip("/") or None
    return AdminAuthConfig(
        api_key=os.getenv("ADMIN_API_KEY") or None,
        api_key_header=os.getenv("ADMIN_API_KEY_HEADER", "X-Admin-API-Key"),
        allow_unauth=os.getenv("ADMIN_API_KEY_ALLOW_UNAUTH", "false").strip().lower() in _TRUE,
        require_auth=os.getenv("ADMIN_API_KEY_REQUIRED", "true").strip().lower() in _TRUE,
        supabase_url=supabase_url,
        supabase_anon_key=(os.getenv("SUPABASE_ANON_KEY") or "").strip() or None,
        supabase_timeout=float(os.getenv("SUPABASE_AUTH_TIMEOUT_SECONDS", "5")),
    )


def _bearer_token(headers) -> str | None:
    value = headers.get("authorization") or ""
    scheme, _, token = value.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()


def _cache_key(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def clear_cache() -> None:
    with _cache_lock:
        _cache.clear()
        _check_times.clear()


def is_supabase_admin(token: str, config: AdminAuthConfig) -> bool:
    """True only if Supabase says this session belongs to an admin. Cached for 60 s."""
    key = _cache_key(token)
    now = time.monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and hit[0] > now:
            return hit[1]

    if len(token) > _MAX_TOKEN_LENGTH or not _JWT_SHAPE.match(token):
        return False
    with _cache_lock:
        _check_times[:] = [t for t in _check_times if t > now - 60.0]
        if len(_check_times) >= _MAX_UNCACHED_CHECKS_PER_MINUTE:
            logger.warning("Too many Supabase admin checks in a minute; refusing")
            return False
        _check_times.append(now)

    try:
        response = requests.post(
            f"{config.supabase_url}/rest/v1/rpc/is_admin",
            headers={
                "apikey": config.supabase_anon_key or "",
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            json={},
            timeout=config.supabase_timeout,
        )
    except requests.RequestException as exc:
        # Not cached: a network hiccup must not lock the admin out for a minute.
        logger.warning("Supabase admin check failed: %s", exc.__class__.__name__)
        return False

    is_admin = response.status_code == 200 and response.json() is True
    with _cache_lock:
        if len(_cache) >= _CACHE_MAX_ENTRIES:
            _cache.clear()
        _cache[key] = (now + _CACHE_TTL_SECONDS, is_admin)
    return is_admin


def check_admin_request(headers, config: AdminAuthConfig | None = None) -> tuple[int, str] | None:
    """Return None when the request may go on, else (status, detail) to refuse it."""
    config = config or load_config()
    if config.allow_unauth:
        return None

    if config.api_key:
        provided = headers.get(config.api_key_header) or headers.get(config.api_key_header.lower())
        if provided and hmac.compare_digest(provided, config.api_key):
            return None

    token = _bearer_token(headers)
    if token and config.supabase_enabled:
        if is_supabase_admin(token, config):
            return None
        return 403, "Forbidden"

    if not config.api_key and not config.supabase_enabled and config.require_auth:
        return 503, "Admin auth not configured"
    if not config.api_key and not config.supabase_enabled:
        return None
    return 401, "Unauthorized"
