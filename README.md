# Predictator back

API (FastAPI + SQLAlchemy) that reads prediction markets (Polymarket), scores them, confirms signals and runs a **simulated** (`paper`) trading engine with risk limits, a circuit breaker, reconciliation and replay.

## Run it locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # set DATABASE_URL and ADMIN_API_KEY
uvicorn backend.main:app --reload --port 8000
```

Run commands from the repo root: the code is the `backend` package. Tables are created on startup if they are missing.

With `MARKET_SOURCE=mock` everything works without network access; `polymarket` reads real markets.

## Tests

```bash
python -m pytest -q
```

They use a throwaway SQLite database, mock market data and paper trading (`tests/conftest.py`). CI (`.github/workflows/ci.yml`) runs them on every pull request.

## Layout

| Folder | What it holds |
|---|---|
| `backend/core/entities` | models, schemas, scoring and confirmation rules |
| `backend/core/use_cases` | scanner, confirmations, trading orchestrator, risk, reconciliation, recovery |
| `backend/adapters` | market sources (`ingest/`), execution adapters (paper, Polymarket), CRUD |
| `backend/frameworks` | FastAPI app (`main.py`), database, scheduler, metrics, logging |
| `backend/entrypoints` | command-line runners: `python -m backend.entrypoints.run_pipeline` |
| `backend/replay` | replays the strategy over stored snapshots |
| `backend/scripts` | one-off maintenance (`init_db`, `reset_db`, cleanups, reports) |

## API

- Public reads: `/markets`, `/markets/{id}`, `/snapshots`, `/signals`, `/orders`, `/fills`, `/positions`, `/health`, `/metrics`.
- Admin (`/admin/*`): run sync / scanner / confirmations / execution / pipeline, enable or disable trading, circuit breaker, reconcile, recover, job runs and the scheduler.

## Admin access

`/admin/*` lets in either of these (`backend/frameworks/admin_auth.py`):

1. **An admin's Supabase session**: header `Authorization: Bearer <access token>`. This is what the admin tab in LuisFigueira sends. The backend calls the `public.is_admin()` RPC of the same Supabase project with that token, so an expired or fake token, or a user who is not admin, gets 403. The answer is cached for 60 s. Needs `SUPABASE_URL` and `SUPABASE_ANON_KEY`.
2. **The static key** `ADMIN_API_KEY` in header `X-Admin-API-Key`, for scripts and cron jobs. Never ship it to a browser.

Browsers can only call the API from the origins in `CORS_ALLOWED_ORIGINS`.

## Money

`EXECUTION_MODE=paper` is the default and the only mode in use: orders and fills are simulated in the database. Real orders would need `EXECUTION_MODE=polymarket`, `POLYMARKET_EXECUTION_ENABLED=true` and `POLYMARKET_DRY_RUN=false` together.
