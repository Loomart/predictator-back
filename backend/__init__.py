"""Predictator backend package.

Layout:
- core/        entities (models, schemas, rules) and use cases (scanner, confirmations, trading)
- adapters/    data sources (ingest), execution adapters and database CRUD
- frameworks/  FastAPI app, database engine, scheduler, metrics, logging
- entrypoints/ command-line runners (sync, scanner, pipeline)
- replay/      historical replay of the strategy
- scripts/     one-off maintenance scripts
"""
