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
