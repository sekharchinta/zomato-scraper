# Zomato-Scraper: Multi-User Isolated Extraction Platform with Per-User Redis Queues, PostgreSQL & Google OAuth

An enterprise-grade, distributed multi-user web scraping, real-time telemetry, and restaurant intelligence platform for Zomato. Built with **Django**, **React (Vite + Tailwind CSS)**, **PostgreSQL** (`zomato-scraper` database, schema `zomato`), **Redis** (DB 1), **Isolated Per-User RQ Worker Pools**, **Google OAuth 2.0**, and **Slack Alerts**.

All operational scripts and verification suites are organized in the [`commands/`](commands/) directory.

---

## Key Features & Architecture

1. **Google OAuth 2.0 & Strict Multi-Tenant Isolation**:
   - Sign in with Google Identity Services (GIS); JWT ID tokens are cryptographically verified in [`backend/scraper_app/auth_views.py`](backend/scraper_app/auth_views.py) via Google's public JWKS keys (`google.oauth2.id_token.verify_oauth2_token`) and bound to HTTP-only Django PostgreSQL sessions (`sessionid`) with CSRF protection (`/api/csrf/`).
   - Every dashboard endpoint (`/api/collection-stats/`, `/api/scrape-status/`, `/api/scrape-data/`, `/api/completed-batches/`, `/api/export-csv/`, `/api/terminate-batch/`, `/api/delete-batch/`) scopes queries strictly to `request.user` and rejects unauthorized cross-user access with **HTTP 403 Forbidden**.
   - Frontend `localStorage` active-request keys are partitioned per user (`zomato_active_request_id_u<userId>`).

2. **Dynamic Per-User Redis Queues (`rq:queue:user_<id>`)**:
   - When an authenticated user starts a pipeline, the platform dynamically allocates an isolated standard RQ list (`rq:queue:user_<id>` in Redis DB 1) with priority discovery tasks (`LPUSH`) and restaurant jobs (`RPUSH`).
   - All pending jobs are natively visible in Redis (`redis-cli -n 1 LRANGE rq:queue:user_<id> 0 -1`) and live in **RQ Dashboard** (`http://127.0.0.1:9181`).
   - Upon completion or termination, empty user queues are automatically purged from Redis RAM and unregistered from RQ Dashboard.

3. **Full End-to-End Isolated Per-User Pipelines**:
   - **`UserProducer`** ([`backend/scraper_app/producers/producer.py`](backend/scraper_app/producers/producer.py)): Isolated per-user request dispatch, URL pushing, and user-scoped queued batch advancement.
   - **`UserURLExtractor`** ([`backend/scraper_app/tasks/url_extractor.py`](backend/scraper_app/tasks/url_extractor.py)): Separate per-user HTTP session (`ZomatoScraper`, geofence cookies, CSRF token) running inside the user's own worker pool.
   - **`UserWorkerPool` & `MultiUserWorkerSupervisor`** ([`backend/scraper_app/workers/worker.py`](backend/scraper_app/workers/worker.py)): Dynamically spawns dedicated OS worker processes (`user-<id>-worker-1..N`) pinned exclusively (`isolated=True`) to each active user's queue, runs per-user `FailedJobsHandler` recovery, and gracefully shuts down workers when that user's queue drains.

4. **Polite Request Delays & 100% Live Scraping**:
   - **General Requests**: `0.4s` delay for pagination and restaurant detail requests.
   - **Reviews Requests**: `1.0s` delay between review pagination requests.
   - **Zero Caching**: Every request performs live location resolution, URL discovery, detail extraction, and review pagination.

5. **Real-Time Slack Alerts**:
   - **Request Completed (`✅`)** & **Low Success Rate (`⚠️` `< 99.0%`)** webhooks with atomic Redis deduplication.

---

## Architecture Flow

```mermaid
flowchart TD
    subgraph Client["React SPA (Port 5173 / 8000)"]
        AUTH["Google OAuth 2.0 Sign-In -> Django Session + CSRF"]
        UI["Multi-Tenant Dashboard & Live Polling"]
        Admin["Django Admin (/admin)"]
    end

    subgraph Producer["Isolated UserProducer (producer.py)"]
        AUTH --> PA["User A: UserProducer(user_A)"]
        AUTH --> PB["User B: UserProducer(user_B)"]
    end

    subgraph Redis["Redis DB 1 (Native RQ Queues)"]
        PA -->|"LPUSH discovery / RPUSH restaurants"| QA["rq:queue:user_<A>"]
        PB -->|"LPUSH discovery / RPUSH restaurants"| QB["rq:queue:user_<B>"]
        RQD["RQ Dashboard (:9181)\nLive Queued / Started / Finished / Failed"]
        QA & QB --> RQD
    end

    subgraph Workers["MultiUserWorkerSupervisor (worker.py)"]
        SUP["Watches rq:active_user_queues & PubSub"]
        SUP -->|"Spawns Pool A (isolated=True)"| WA["UserWorkerPool(user_<A>)\nURL Extractor -> Details -> Reviews -> Upsert"]
        SUP -->|"Spawns Pool B (isolated=True)"| WB["UserWorkerPool(user_<B>)\nURL Extractor -> Details -> Reviews -> Upsert"]
        QA <--> WA
        QB <--> WB
    end

    subgraph Postgres["PostgreSQL ('zomato-scraper', Schema 'zomato')"]
        WA & WB --> DB[("zomato_batches, zomato_jobs,\nzomato_restaurants, latlong_data, user_profiles")]
    end
```

---

## Installation & Setup

### 1. Clone & Setup Virtual Environment
```bash
git clone https://github.com/sekharchinta/zomato-scraper.git
cd Zomato_rq

python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

cd frontend && npm install && cd ..
```

### 2. Configure Environment Variables
```bash
cp .env.example .env
```
Configure PostgreSQL (`zomato-scraper`, schema `zomato`), Redis DB `1` (and Celery broker/result DBs `3`/`4`), `GOOGLE_CLIENT_ID` / `GOOGLE_CLIENT_SECRET`, and optional Slack / LAN origin overrides (`EXTRA_ALLOWED_HOSTS`, `EXTRA_CORS_ORIGINS`, `EXTRA_CSRF_ORIGINS`).

### 3. Setup PostgreSQL Database & Migrate
```sql
CREATE DATABASE "zomato-scraper";
\c "zomato-scraper"
CREATE SCHEMA IF NOT EXISTS zomato;
```
```bash
cd backend && ../venv/bin/python manage.py migrate
```

---

## Running the Platform

Run the services in separate terminals (with `/home/sekhar/Gamyam/Zomato_rq/venv` activated, or calling `../venv/bin/...` from `backend/`):

| Terminal | Command | Endpoint / Role |
| :--- | :--- | :--- |
| **1. Backend API** | `cd backend && ../venv/bin/python manage.py runserver 0.0.0.0:8000` | `http://127.0.0.1:8000` (API + Django Admin `/admin`) |
| **2. Extraction Worker** | `cd worker && ../venv/bin/python -m worker_app.run --role extraction --workers 2` | Standalone (`worker/`) dedicated to `zomato_extraction` (`extract_urls_task`) |
| **3. Restaurant Worker** | `cd worker && ../venv/bin/python -m worker_app.run --role restaurant --workers 6` | Standalone (`worker/`) dedicated to `zomato` (`process_restaurant_task`) |
| **4. Scheduler Worker** | `cd worker && ../venv/bin/python -m worker_app.run --role scheduler --workers 2` | Standalone (`worker/`) dedicated to `zomato_scheduler` (Beat `run_fair_feeder` & `recover_failed`) |
| **5. Celery Beat** | `cd backend && ../venv/bin/celery -A zomato_scraper beat --loglevel=info` | Periodic `fair-feeder` (1 min) & `recover-failed-jobs` (5 min) |
| **6. Flower Monitor** | `cd backend && ../venv/bin/celery -A zomato_scraper flower --port=5555` | `http://127.0.0.1:5555` (Live Celery workers & tasks) |
| **7. Frontend (Dev)** | `cd frontend && npm run dev` | `http://localhost:5173` (Vite dev server with `/api` & `/admin` proxy) |

For production bundle serving directly via Django:
```bash
cd frontend && npm run build
```

---

## Sharing on the Same Wi-Fi Network

Because Google Identity Services restricts plain HTTP OAuth logins to `localhost` / `127.0.0.1`:
1. Ensure OpenSSH server is running on the host (`sudo apt install -y openssh-server && sudo systemctl enable --now ssh && sudo ufw allow 22/tcp`).
2. From the teammate's laptop on the same Wi-Fi, forward ports locally:
   ```bash
   ssh -N -L 5173:localhost:5173 -L 5555:localhost:5555 <linux_username>@<host_wifi_ip>
   ```
3. Open `http://localhost:5173` (Dashboard) and `http://localhost:5555` (Flower) in the teammate's browser.

---

## Repository Structure

```text
Zomato_rq/
├── venv/                            # Shared project Python virtual environment
├── requirements.txt                 # Shared Python requirements (Django, Celery, Beat, Flower, etc.)
├── worker/                          # 100% pure-Celery worker package (zero business logic / DB / Django dependency)
│   ├── docker-compose.worker.yml    # Deploy worker nodes remotely using shared zomato-scraper image
│   ├── requirements.txt             # celery[redis], redis, requests, tzdata
│   └── worker_app/                  # Pulls Redis queue jobs -> POSTs to backend /api/internal/worker/* with retries
├── backend/
│   ├── manage.py
│   ├── config.py
│   ├── scraper.py
│   ├── zomato_scraper/              # Settings (CORS, CSRF, PostgreSQL, Redis, Celery, IST), URLs, Celery app
│   ├── scraper_app/
│   │   ├── admin.py                 # Django Admin + Superuser PeriodicTasks (`Jobs Limit Per Run`)
│   │   ├── beat_scheduler.py        # ZomatoDatabaseScheduler (preserves Admin PeriodicTask edits)
│   │   ├── models.py                # ScrapeBatch, RestaurantJob, RestaurantRecord, LatLongData, UserProfile
│   │   ├── tasks.py                 # Shared logic + Celery tasks: extract_urls, process_restaurant, run_fair_feeder, recover_failed
│   │   └── views/                   # Modular DRF APIs, internal_worker_views.py, FairQueue, FailedJobsHandler, BaseTask
│   └── tests/                       # Django API/auth/pipeline tests & scraper unit tests
├── frontend/                        # React SPA (Vite, Tailwind CSS, Lucide React)
├── Dockerfile
├── docker-compose.yml
└── .env
```

---

## Running Automated Tests

Run the entire automated test suite across Django APIs, Google OAuth, Slack Alerts, Multi-Tenant Isolation, Dynamic Fair Queues, Periodic Tasks Admin, IST Timezone, and Core Scraper Engine:

```bash
cd backend && ../venv/bin/python manage.py test tests -v 2
```

---

## Connecting Local pgAdmin 4 to Docker PostgreSQL

Docker `zomato-postgres` is bound to `127.0.0.1:5433:5432` (to avoid conflicting with local host PostgreSQL on `5432`):

1. Start/recreate Docker Postgres:
   ```bash
   sudo docker compose up -d --force-recreate postgres
   ```
2. In **pgAdmin 4** -> **Register -> Server**:
   - **Host**: `127.0.0.1`
   - **Port**: `5433`
   - **Maintenance database**: `zomato-scraper` (or `POSTGRES_DB` from `.env`)
   - **Username / Password**: `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env`
3. Verify schema `zomato` tables (`zomato_batches`, `zomato_jobs`, `zomato_restaurants`, `latlong_data`) in **Query Tool**:
   ```sql
   SELECT requestid, city, location, status, total_restaurants, completed_jobs, failed_jobs, progress, extraction_task_id
   FROM zomato.zomato_batches ORDER BY created_at DESC LIMIT 10;

   SELECT stage, COUNT(*) AS total, COUNT(*) FILTER (WHERE celery_task_id <> '') AS queued_in_redis
   FROM zomato.zomato_jobs GROUP BY stage ORDER BY total DESC;

   SELECT id, requestid, restaurant_id, name, city, rating, total_reviews, scraped_at
   FROM zomato.zomato_restaurants ORDER BY id DESC LIMIT 25;
   ```
