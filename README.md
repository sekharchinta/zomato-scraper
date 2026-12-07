# Zomato-Scraper: Distributed Multi-User Scraping, Fair-Queue Celery Pipeline & RedisTimeSeries Monitoring

A multi-user Zomato restaurant and review scraping platform built with **React (Vite + Tailwind CSS)**, **Django & Django REST Framework (DRF)**, **PostgreSQL** (`zomato` schema), **Redis** + **Pure Celery Workers**, **Celery Beat (`django-celery-beat`)**, **Flower**, and single-container **RedisTimeSeries + Grafana** monitoring.

---

## Table of Contents

1. [Architecture & Services](#architecture--services)
2. [End-to-End Pipeline Flow](#end-to-end-pipeline-flow)
3. [Project Structure](#project-structure)
4. [Prerequisites & Environment Variables](#prerequisites--environment-variables)
5. [Installation & Running with Docker Compose (Recommended)](#installation--running-with-docker-compose-recommended)
6. [Installation & Running Locally Without Docker](#installation--running-locally-without-docker)
7. [Running Standalone Remote Workers](#running-standalone-remote-workers)
8. [Useful Operations & Verification Commands](#useful-operations--verification-commands)
9. [Monitoring & Updating Grafana Dashboards](#monitoring--updating-grafana-dashboards)
10. [Database Schema & Redis DB Allocation](#database-schema--redis-db-allocation)
11. [Testing](#testing)

---

## Architecture & Services

All scraping, parsing, fair-queue scheduling, retry recovery, and PostgreSQL persistence live in `backend/`. The `worker/` package runs **pure Celery workers** with zero Django/DB dependencies—workers pull tasks from Redis and dispatch execution back to `backend/` over authenticated internal HTTP callbacks (`/api/internal/worker/...` using `X-Worker-Secret`).

### Docker Compose Services & URLs

| Service | Container | Purpose | Local URL / Port |
| --- | --- | --- | --- |
| `backend` | `zomato-backend` | Django + DRF API, Admin, internal worker/metrics endpoints, and compiled React SPA | http://localhost:8000/ <br> http://localhost:8000/admin/ |
| `worker` | `zomato-worker` | Restaurant detail & review scraping queue (`--role restaurant --workers 6`, queue `zomato`) | — |
| `extraction-worker` | `zomato-extraction-worker` | URL extraction queue (`--role extraction --workers 2`, queue `zomato_extraction`) | — |
| `scheduler-worker` | `zomato-scheduler-worker` | Fair-feeder & failed-job recovery queue (`--role scheduler --workers 2`, queue `zomato_scheduler`) | — |
| `beat` | `zomato-beat` | Celery Beat (`ZomatoDatabaseScheduler`) triggering periodic fair-feeder & recovery tasks | — |
| `flower` | `zomato-flower` | Live Celery worker & task monitor + Prometheus `/metrics` endpoint | http://localhost:5555/ |
| `monitoring` | `zomato-monitoring` | Single-container RedisTimeSeries (`127.0.0.1:6379`) + Python collector + Grafana `12.1.0` | http://localhost:3000/ |
| `postgres` | `zomato-postgres` | PostgreSQL 16 database (`zomato-scraper`, schema `zomato`) | `127.0.0.1:5433` -> `5432` |
| `redis` | `zomato-redis` | Redis 7 broker, result backend, and queue metadata | `127.0.0.1:6380` -> `6379` |

---

## End-to-End Pipeline Flow

```text
React SPA (http://localhost:8000/)
   │
   ├─ 1. Google OAuth 2.0 (/api/auth/google/) ──► Django Session + CSRF (/api/csrf/)
   ├─ 2. Search Locations (/api/search-locations/) ──► stores LatLongData (latlong_data)
   ├─ 3. Start Scrape (/api/start-scrape/) ──► creates ScrapeBatch (zomato_batches)
   │                                            enqueues extract_urls_task ──► [zomato_extraction]
   ▼
extraction-worker (2 workers)
   └─ pulls extract_urls_task ──► POST /api/internal/worker/extract-urls/
                                   └─ creates pending RestaurantJob rows (zomato_jobs)
                                      and triggers Fair Feeder
   ▼
beat (ZomatoDatabaseScheduler) & scheduler-worker (2 workers)
   ├─ every 60s: run_fair_feeder ──► POST /api/internal/worker/run-fair-feeder/
   │    └─ enforces per-user & global queue windows (default 40),
   │       enqueues process_restaurant_task ──► [zomato]
   └─ every 300s: recover_failed_restaurant_jobs ──► POST /api/internal/worker/recover-failed/
   ▼
worker (6 concurrent workers)
   └─ pulls process_restaurant_task ──► POST /api/internal/worker/process-restaurant/
                                         ├─ scrapes restaurant details & reviews (with polite delays)
                                         ├─ writes RestaurantRecord (zomato_restaurants)
                                         ├─ updates RestaurantJob stage & ScrapeBatch progress
                                         └─ advances next queued batch & sends Slack alerts if configured
   ▼
Frontend Polling & Export
   ├─ /api/scrape-status/<request_id>/, /api/scrape-data/<request_id>/, /api/collection-stats/
   └─ /api/export-csv/<request_id>/ (user-scoped CSV download)
```

### Job & Batch States
- **`ScrapeBatch.status`:** `queued`, `in_progress`, `processing_restaurants`, `terminated`, `completed`, `failed`
- **`RestaurantJob.stage`:** `pending`, `processing_details`, `details_failed`, `details_done`, `processing_reviews`, `reviews_failed`, `completed`, `failed_all_retries`, `terminated`
- **Celery Behavior:** `acks_late=True`, `reject_on_worker_lost=True`, `CELERY_WORKER_PREFETCH_MULTIPLIER=1`, `CELERY_TASK_MAX_RETRIES=3`, timezone `Asia/Kolkata`.

---

## Project Structure

```text
.
├── Dockerfile                          # Multi-stage build: Node 20 (Vite SPA) + Python 3.12 (backend + worker)
├── docker-compose.yml                  # Full stack orchestration (postgres, redis, backend, workers, beat, flower, monitoring)
├── requirements.txt                    # Python dependencies for backend & full stack
├── backend/
│   ├── config.py                       # Zomato endpoints, delays, pagination, .env loader
│   ├── manage.py
│   ├── zomato_scraper/
│   │   ├── settings.py                 # PostgreSQL schema, Redis DBs, Celery queues/Beat, DRF, OAuth, CORS/CSRF
│   │   ├── urls.py                     # SPA, /api/..., /api/internal/worker/..., /internal/metrics/..., /admin/
│   │   ├── celery.py                   # Celery app & Beat setup
│   │   └── test_runner.py              # PostgreSQL schema-aware test runner
│   ├── scraper_app/
│   │   ├── models.py                   # ScrapeBatch, LatLongData, RestaurantJob, RestaurantRecord, UserProfile
│   │   ├── tasks.py                    # Backend Celery task definitions & shared execution logic
│   │   ├── beat_scheduler.py           # ZomatoDatabaseScheduler (preserves Django Admin schedule edits)
│   │   ├── monitoring_views.py         # /internal/metrics/redis-timeseries/ endpoint
│   │   ├── serializers/                # DRF serializers
│   │   └── views/                      # Modular DRF API views & internal worker callback endpoints
│   └── tests/                          # Django, DRF, auth, isolation, scraper, Slack, and monitoring view tests
├── frontend/                           # React 18 + Vite + Tailwind CSS SPA (compiled into frontend/dist)
├── worker/
│   ├── docker-compose.worker.yml       # Standalone compose file for scaling remote pure-Celery workers
│   ├── .env.example                    # Template for remote worker nodes
│   ├── requirements.txt                # Minimal dependencies (celery[redis], redis, requests, tzdata)
│   ├── worker_app/
│   │   ├── celery_app.py               # Standalone Celery app
│   │   ├── config.py                   # Worker Redis & backend callback config
│   │   ├── tasks.py                    # Pure HTTP-dispatching Celery tasks
│   │   └── run.py                      # CLI launcher (--role extraction|restaurant|scheduler|all --workers N)
│   └── tests/                          # Standalone worker unit tests
└── monitoring/
    ├── Dockerfile                      # Single container: redis:8.2-bookworm + Grafana 12.1.0 + redis-datasource
    ├── entrypoint.sh                   # Starts RedisTimeSeries (setpriv + redistimeseries.so), Grafana, and collector
    ├── README.md                       # Detailed monitoring operations guide
    ├── .env.monitoring.example         # Grafana env template
    ├── redis-timeseries-collector/     # Unified 15s polling collector (Django, Flower, Redis, /proc, Docker socket)
    ├── grafana/
    │   ├── provisioning/               # Datasource (RedisTimeSeries) & dashboard provider config
    │   └── dashboards/                 # 4 provisioned Grafana dashboard JSON files
    └── tests/                          # Collector & dashboard JSON validation tests
```

---

## Prerequisites & Environment Variables

### Prerequisites
- **Docker** & **Docker Compose v2** (`docker compose`) — recommended for running the full stack.
- For local non-Docker runs: **Python 3.12+**, **Node.js 20+**, **PostgreSQL 16**, and **Redis 7+**.

### Environment File (`.env`)
Create a `.env` file in the repository root before starting the stack. Key variables read by `settings.py`, `docker-compose.yml`, and `monitoring/`:

```env
# --- General ---
TZ=Asia/Kolkata
TIME_ZONE=Asia/Kolkata
DJANGO_SECRET_KEY=replace-with-a-strong-secret-key

# --- PostgreSQL ---
POSTGRES_DB=zomato-scraper
POSTGRES_USER=postgres
POSTGRES_PASSWORD=replace-with-postgres-password
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_SCHEMA=zomato
# Host port overrides when running via docker-compose.yml (avoid collisions with local services)
DOCKER_POSTGRES_HOST_PORT=5433

# --- Redis & Celery ---
REDIS_HOST=redis
REDIS_PORT=6379
REDIS_PASSWORD=
DOCKER_REDIS_HOST_PORT=6380
REDIS_DB=1
CELERY_REDIS_DB=3
CELERY_RESULT_REDIS_DB=4
SINGLE_QUEUE_NAME=zomato
CELERY_TASK_MAX_RETRIES=3
CELERY_FAIR_FEEDER_INTERVAL=60.0
CELERY_FAILED_RECOVERY_INTERVAL=300.0

# --- Fair Queue Tuning ---
ZOMATO_FAIR_PER_USER_WINDOW=40
ZOMATO_FAIR_SINGLE_USER_WINDOW=40
ZOMATO_FAIR_MAX_GLOBAL_QUEUED=40

# --- Internal Worker & Metrics Authentication (Required by docker-compose.yml) ---
WORKER_INTERNAL_SECRET=replace-with-long-random-secret

# --- Grafana Monitoring (Required by docker-compose.yml) ---
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=replace-with-strong-grafana-password

# --- Google OAuth 2.0 ---
GOOGLE_CLIENT_ID=your-google-oauth-client-id.apps.googleusercontent.com
GOOGLE_CLIENT_SECRET=your-google-oauth-client-secret
GOOGLE_PROJECT_ID=your-google-project-id

# --- Optional: Slack Alerts ---
SLACK_ALERT_ENABLED=false
SLACK_WEBHOOK_URL=
SLACK_BOT_TOKEN=
SLACK_CHANNEL=
SLACK_MIN_SUCCESS_RATE=99.0

# --- Optional: Extra CORS / CSRF / Hosts (comma-separated) ---
EXTRA_CORS_ORIGINS=
EXTRA_CSRF_ORIGINS=
EXTRA_ALLOWED_HOSTS=
```

> **Note:** When running **outside** Docker (locally via `venv`) while using Docker's Postgres/Redis containers, set `POSTGRES_HOST=127.0.0.1`, `POSTGRES_PORT=5433`, `REDIS_HOST=127.0.0.1`, `REDIS_PORT=6380`, and `BACKEND_INTERNAL_URL=http://127.0.0.1:8000`.

---

## Installation & Running with Docker Compose (Recommended)

From `/home/sekhar/Gamyam/Zomato_rq`:

### 1. Validate Configuration & Build Everything
```bash
docker compose config --quiet
docker compose build
```

### 2. Start the Entire Stack (Backend + 6 Restaurant Workers + Extraction/Scheduler Workers + Beat + Flower + Monitoring)
```bash
docker compose up -d
```

This automatically:
- Starts `postgres` and `redis` and waits for healthchecks.
- Creates the `zomato` schema in PostgreSQL, runs `python manage.py migrate --noinput`, and starts Django on port `8000`.
- Starts `worker` (`zomato-worker`) with **6 concurrent workers** (`--role restaurant --workers 6`), `extraction-worker` (`--workers 2`), `scheduler-worker` (`--workers 2`), `beat`, `flower` (port `5555`), and `monitoring` (Grafana on port `3000`).

### 3. Start Only Backend + 6 Workers (or Restart Specific Services)
```bash
# Start backend and the 6-worker restaurant service
docker compose up -d backend worker

# Rebuild and restart after code edits
docker compose up -d --build backend monitoring
```

### 4. Create a Django Admin Superuser (First Time)
```bash
docker compose exec backend python manage.py createsuperuser
```

### 5. Stop Safely (Preserve Data Volumes)
```bash
docker compose down
```
> **Warning:** Do **not** run `docker compose down -v` unless you intentionally want to wipe `zomato_pg_data`, `zomato_redis_data`, `zomato_grafana_data`, and `zomato_metrics_redis_data`.

---

## Installation & Running Locally Without Docker

### 1. Install Backend & Worker Python Dependencies
```bash
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 2. Build Frontend SPA (or Run Vite Dev Server)
```bash
cd frontend
npm ci
npm run build        # outputs compiled SPA to frontend/dist (served by Django at /)
# OR for live frontend HMR during development:
# npm run dev        # runs Vite dev server on http://localhost:5173
cd ..
```

### 3. Prepare PostgreSQL & Run Migrations
Ensure PostgreSQL and Redis are running and `.env` points to them (`POSTGRES_HOST`, `POSTGRES_PORT`, `REDIS_HOST`, `REDIS_PORT`), then:
```bash
source venv/bin/activate
cd backend
python manage.py migrate
python manage.py createsuperuser
```

### 4. Run Backend & Workers in Separate Terminals

- **Terminal 1 — Django Backend:**
  ```bash
  source venv/bin/activate
  cd backend
  python manage.py runserver 0.0.0.0:8000
  ```

- **Terminal 2 — Celery Workers (6 concurrent workers for all queues):**
  ```bash
  source venv/bin/activate
  cd worker
  python -m worker_app.run --role all --workers 6
  ```
  *(Or start role-dedicated pools matching Docker Compose: `--role restaurant --workers 6`, `--role extraction --workers 2`, and `--role scheduler --workers 2`.)*

- **Terminal 3 — Celery Beat Scheduler:**
  ```bash
  source venv/bin/activate
  cd backend
  celery -A zomato_scraper beat --loglevel=info --pidfile=
  ```

- **Terminal 4 — Flower (Optional):**
  ```bash
  source venv/bin/activate
  cd backend
  celery -A zomato_scraper flower --port=5555 --address=0.0.0.0
  ```

---

## Running Standalone Remote Workers

To run pure Celery workers on a separate machine pointing to your main server's Redis & Backend API:

1. Copy `worker/.env.example` to `worker/.env` and configure:
   - `BACKEND_INTERNAL_URL=https://<MAIN_SERVER_DOMAIN>`
   - `WORKER_INTERNAL_SECRET=<exact secret from main .env>`
   - `WORKER_REQUIRE_TLS=true`
   - `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD` (or TLS `CELERY_BROKER_URL` / `CELERY_RESULT_BACKEND`)
2. Start the worker containers from `worker/`:
   ```bash
   cd worker
   docker compose -f docker-compose.worker.yml up -d --build
   ```
   Or install only `worker/requirements.txt` in a Python virtualenv and run `python -m worker_app.run --role restaurant --workers 6`.

---

## Useful Operations & Verification Commands

### Docker Status & Logs
```bash
# Check status and health of all containers
docker compose ps

# Follow logs for backend, 6-worker service, beat, or monitoring
docker compose logs -f backend
docker compose logs -f worker
docker compose logs -f beat
docker compose logs --tail=50 monitoring
```

### Verify Endpoints
```bash
curl -fsS http://localhost:8000/api/csrf/ && echo ""
curl -fsS http://localhost:3000/api/health && echo ""
curl -sI http://localhost:5555/ | head -n 5
```

### Inspect RedisTimeSeries Inside `zomato-monitoring`
```bash
docker compose exec monitoring redis-cli KEYS 'zomato:*' | sort
docker compose exec monitoring redis-cli TS.INFO zomato:jobs:queued
docker compose exec monitoring redis-cli TS.GET zomato:jobs:queued
docker compose exec monitoring redis-cli TS.QUERYINDEX metric=batches_by_status
```

---

## Monitoring & Updating Grafana Dashboards

Grafana runs at **http://localhost:3000** (credentials from `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` in `.env`) with the `RedisTimeSeries` datasource (`uid: eg68ent00tblsb`) and four provisioned dashboards under **Dashboards -> Zomato Scraper**:
- `Zomato - Job Monitoring` ([monitoring/grafana/dashboards/zomato-job-monitoring.json](monitoring/grafana/dashboards/zomato-job-monitoring.json))
- `Zomato Overview` ([monitoring/grafana/dashboards/zomato-overview.json](monitoring/grafana/dashboards/zomato-overview.json))
- `Zomato Celery Workers` ([monitoring/grafana/dashboards/zomato-celery.json](monitoring/grafana/dashboards/zomato-celery.json))
- `Zomato Infrastructure` ([monitoring/grafana/dashboards/zomato-infrastructure.json](monitoring/grafana/dashboards/zomato-infrastructure.json))

### Updating a Provisioned Dashboard
Because `./monitoring/grafana/dashboards` is bind-mounted read-only (`:ro`) into `/var/lib/grafana/dashboards`:
1. Open the dashboard in Grafana at **http://localhost:3000** and click **Edit** to adjust panels/queries (`TS.RANGE`, `TS.MRANGE`, or `TS.GET` against `RedisTimeSeries`).
2. Open **Dashboard settings -> JSON Model** (or **Save -> Copy JSON to clipboard**), keep `"id": null` and the existing `"uid"`, and overwrite the matching `.json` file in `monitoring/grafana/dashboards/`.
3. Grafana polls the directory automatically every ~10s (or run `docker compose restart monitoring`).

For more monitoring details, see [monitoring/README.md](monitoring/README.md).

---

## Database Schema & Redis DB Allocation

### PostgreSQL Tables (`POSTGRES_SCHEMA=zomato`)
- `zomato_batches` (`ScrapeBatch`) — batch UUID (`requestid`), city/location, coordinates, status, progress, counts, Celery task IDs.
- `latlong_data` (`LatLongData`) — location search results and coordinates linked to `requestid` and `user`.
- `zomato_jobs` (`RestaurantJob`) — per-restaurant scraping stage, retry counters, review page progress, and Celery task ID.
- `zomato_restaurants` (`RestaurantRecord`) — scraped restaurant details, ratings, timings, contact info, and reviews.
- `zomato_user_profiles` (`UserProfile`) — user profile/metadata.
- `django_celery_beat_*` — persisted periodic schedules (`fair-feeder-every-1-minute`, `recover-failed-jobs-every-5-minutes`).

### Redis Logical Databases
| DB | Live / Test | Purpose |
| --- | --- | --- |
| DB `1` | Live | App fair-queue / coordination metadata (`REDIS_DB=1`) |
| DB `2` | Test | Isolated test queue DB (`TEST_REDIS_DB=2`) |
| DB `3` | Live | Celery Broker (`CELERY_REDIS_DB=3`) |
| DB `4` | Live | Celery Result Backend (`CELERY_RESULT_REDIS_DB=4`) |
| DB `5` | Test | Isolated test Celery Broker (`TEST_CELERY_REDIS_DB=5`) |
| DB `6` | Test | Isolated test Celery Result Backend (`TEST_CELERY_RESULT_REDIS_DB=6`) |

---

## Testing

### Monitoring Collector & Dashboard Tests
```bash
python3 -m unittest monitoring/tests/test_collector_and_dashboards.py
```

### Standalone Worker Tests
```bash
PYTHONPATH=worker python3 -m unittest worker/tests/test_worker_standalone.py
```

### Django Backend & API Tests
Requires PostgreSQL and Redis accessible with your configured test DB settings (`IS_TESTING` automatically isolates Redis to DBs `2`, `5`, `6`):
```bash
cd backend
python manage.py test tests
```
