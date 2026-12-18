"""ASGI entry point: `uvicorn backend.main:app`."""
from backend.frameworks.main import app

__all__ = ["app"]
