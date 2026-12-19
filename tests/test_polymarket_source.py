from datetime import datetime, timezone

from backend.adapters.ingest.polymarket_source import PolymarketSource


def test_request_params_skip_markets_already_ended(monkeypatch):
    monkeypatch.setenv("POLYMARKET_MARKETS_URL", "https://example.test/markets?order=volume24hr")
    source = PolymarketSource()
    now = datetime(2026, 12, 19, 1, 2, 3, tzinfo=timezone.utc)
    assert source.request_params(now) == {"end_date_min": "2026-12-19T01:02:03Z"}


def test_request_params_respect_url_end_date(monkeypatch):
    monkeypatch.setenv("POLYMARKET_MARKETS_URL", "https://example.test/markets?end_date_min=2027-01-01")
    assert PolymarketSource().request_params() == {}
