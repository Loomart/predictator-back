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

### With Docker (API + Postgres)

```bash
docker compose up --build     # API on http://localhost:8000, admin key "local-dev-key"
curl -X POST -H "X-Admin-API-Key: local-dev-key" localhost:8000/admin/run-pipeline
```

## Deploy (free: Supabase + GitHub Actions + Render)

Nothing runs 24 h. Three free pieces share one database:

| Piece | Where | What it does |
|---|---|---|
| Database | a free Supabase project, separate from LuisFigueira's | Postgres. Tables are created by the first run. |
| Pipeline | GitHub Actions, `.github/workflows/pipeline.yml` | every 15 min: sync → scanner → confirmations → simulated orders; daily cleanup of snapshots older than 30 days |
| API | Render free web service, `render.yaml` | what the LuisFigueira admin tab calls; sleeps when idle and wakes on the first request (~30-60 s) |

Setup:

1. **Supabase**: new project → *Connect* → copy the **Session pooler** URI (GitHub Actions and Render have no IPv6, so not the direct connection) and put the database password in it.
2. **GitHub** (this repo → Settings → Secrets and variables → Actions): secret `DATABASE_URL` = that URI (runs are skipped while it is missing; set the variable `PIPELINE_ENABLED` = `false` to pause). Run the *Pipeline* workflow once by hand (*Actions → Pipeline → Run workflow*) to create the tables.
3. **Render**: *New → Blueprint* → this repo. Fill `DATABASE_URL` (same URI) and `SUPABASE_URL` / `SUPABASE_ANON_KEY` (LuisFigueira's project, for admin sign-in). The URL Render gives (`https://predictator-api-….onrender.com`) is what LuisFigueira uses.

Notes:
- The trading on/off switch is stored in the database (`app_settings`), so the panel's switch also stops the scheduled runs.
- GitHub may start scheduled runs a few minutes late, and disables schedules in a public repo after 60 days without commits (it emails you; one click re-enables it).
- Money is simulated: the workflow and `render.yaml` pin `EXECUTION_MODE=paper`.

### Other ways

The `Dockerfile` runs on any always-on Docker host (one instance, one worker; set `SCHEDULER_AUTOSTART=true` there so the pipeline loops inside the API). `deploy/pi/` has a ready setup for a Raspberry Pi or home server (API, Postgres, daily backups, HTTPS through Tailscale Funnel) with a guide in Spanish: [deploy/pi/README.md](deploy/pi/README.md).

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

Every route except `/` needs an admin (see below).

- Reads: `/markets`, `/markets/{id}`, `/snapshots`, `/signals`, `/orders`, `/fills`, `/positions`, `/health`, `/metrics`, `/docs`.
- Actions (`/admin/*`): run sync / scanner / confirmations / execution / pipeline, enable or disable trading, circuit breaker, reconcile, recover, job runs and the scheduler.

## Admin access

Every route but `/` lets in either of these (`backend/frameworks/admin_auth.py`):

1. **An admin's Supabase session**: header `Authorization: Bearer <access token>`. This is what the admin tab in LuisFigueira sends. The backend calls the `public.is_admin()` RPC of the same Supabase project with that token, so an expired or fake token, or a user who is not admin, gets 403. The answer is cached for 60 s. Needs `SUPABASE_URL` and `SUPABASE_ANON_KEY`.
2. **The static key** `ADMIN_API_KEY` in header `X-Admin-API-Key`, for scripts and cron jobs. Never ship it to a browser.

Browsers can only call the API from the origins in `CORS_ALLOWED_ORIGINS`.

## Money

`EXECUTION_MODE=paper` is the default and the only mode in use: orders and fills are simulated in the database. Real orders would need `EXECUTION_MODE=polymarket`, `POLYMARKET_EXECUTION_ENABLED=true` and `POLYMARKET_DRY_RUN=false` together.
