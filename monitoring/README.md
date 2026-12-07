# Zomato Scraper Monitoring (Single-Container RedisTimeSeries + Grafana)

All monitoring runs in a **single container** (`zomato-monitoring`), bundling:

- **RedisTimeSeries (`redis:8.2-bookworm`)** listening internally on `127.0.0.1:6379` (persisted in `zomato_metrics_redis_data`)
- **Unified Python Collector** (`collector.py`) polling every 15s (30-day retention) from:
  - Django `/internal/metrics/redis-timeseries/` (batches, job stages, retries, scraped totals, PostgreSQL connections & DB size)
  - Flower `/metrics` (workers online, currently executing tasks, event rates, task runtime avg/p95)
  - App Redis `redis:6379` (Celery broker queue depths, memory, clients, ops/sec, hit rate)
  - Host `/proc` (CPU busy %, available memory, memory used %, 1m load)
  - Read-only Docker Engine socket `/var/run/docker.sock` (per-container CPU % and memory working set)
- **Grafana (`12.1.0`)** on `http://127.0.0.1:3000` with `redis-datasource` (`uid: eg68ent00tblsb`) and four provisioned dashboards under **Zomato Scraper**:
  - `Zomato - Job Monitoring`
  - `Zomato Overview`
  - `Zomato Celery Workers`
  - `Zomato Infrastructure`

No Prometheus, cAdvisor, Node Exporter, Redis Exporter, or Postgres Exporter containers are used.

## Start / Upgrade Safely

From the project root:

```bash
docker compose config --quiet
sudo docker compose up -d --build backend monitoring
# Remove legacy multi-container Prometheus/exporter containers if previously started:
sudo docker compose up -d --remove-orphans
```

Do not run `docker compose down -v` so existing volumes (`zomato_pg_data`, `zomato_redis_data`, `zomato_grafana_data`, `zomato_metrics_redis_data`) are preserved.

## Verify

```bash
# Check container health (RedisTimeSeries + Grafana + Collector)
sudo docker compose ps monitoring

# Inspect collector logs
sudo docker compose logs --tail=50 monitoring

# Inspect stored RedisTimeSeries keys inside the single monitoring container
sudo docker compose exec monitoring redis-cli TS.QUERYINDEX metric=batches_by_status
sudo docker compose exec monitoring redis-cli TS.GET zomato:jobs:queued
```

Open Grafana at `http://localhost:3000` and open **Dashboards -> Zomato Scraper**.
