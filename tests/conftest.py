"""Shared test setup: a throwaway SQLite database, mock market data and paper trading."""
import os
import tempfile
from pathlib import Path

import pytest

_DB_DIR = tempfile.mkdtemp(prefix="predictator-tests-")
os.environ["DATABASE_URL"] = f"sqlite:///{Path(_DB_DIR) / 'test.db'}"
os.environ["MARKET_SOURCE"] = "mock"
os.environ["EXECUTION_MODE"] = "paper"
os.environ["ADMIN_API_KEY"] = "test-admin-key"
os.environ["ADMIN_API_KEY_REQUIRED"] = "true"
os.environ["ADMIN_API_KEY_ALLOW_UNAUTH"] = "false"
os.environ["SUPABASE_URL"] = "https://example.supabase.co"
os.environ["SUPABASE_ANON_KEY"] = "test-anon-key"
os.environ["CORS_ALLOWED_ORIGINS"] = "https://luis-figueira.net,http://localhost:5173"

ADMIN_HEADERS = {"X-Admin-API-Key": "test-admin-key"}


@pytest.fixture(scope="session")
def client():
    from fastapi.testclient import TestClient

    from backend.main import app

    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def admin_headers():
    return dict(ADMIN_HEADERS)
