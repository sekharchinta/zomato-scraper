# Zomato RedisTimeSeries Monitoring (Single-Container Grafana + RedisTimeSeries)

All monitoring for Zomato Scraper runs in a **single container** (`zomato-monitoring`), without Prometheus or external exporter containers:

- **RedisTimeSeries (`redis:8.2-bookworm`)**: internal `127.0.0.1:6379` inside `zomato-monitoring`, persisted in `zomato_metrics_redis_data` (30-day retention, 15s polling interval).
- **Unified Python Collector (`monitoring/redis-timeseries-collector/collector.py`)**: collects aggregate PostgreSQL/Django batch & job metrics (`/internal/metrics/redis-timeseries/`), Celery worker & task metrics (Flower `/metrics`), Celery broker queue depths & Redis health (`redis:6379`), host CPU/memory (`/proc`), and container CPU/memory (`/var/run/docker.sock` read-only).
- **Grafana (`12.1.0`)**: `http://127.0.0.1:3000`, provisioned with the `RedisTimeSeries` datasource (`uid: eg68ent00tblsb`) and four dashboards under **Zomato Scraper**:
  - `Zomato - Job Monitoring` (`monitoring/grafana/dashboards/zomato-job-monitoring.json`)
  - `Zomato Overview` (`monitoring/grafana/dashboards/zomato-overview.json`)
  - `Zomato Celery Workers` (`monitoring/grafana/dashboards/zomato-celery.json`)
  - `Zomato Infrastructure` (`monitoring/grafana/dashboards/zomato-infrastructure.json`)

## Apply & Start Safely

From the project root:

```bash
# Validate Compose configuration
docker compose config --quiet

# Build and start backend (updated internal metrics endpoint) and single monitoring container
sudo docker compose up -d --build --remove-orphans backend monitoring
```

Do **not** run `docker compose down -v`; existing PostgreSQL (`zomato_pg_data`), app Redis (`zomato_redis_data`), Grafana (`zomato_grafana_data`), and RedisTimeSeries (`zomato_metrics_redis_data`) volumes are preserved.

## Verify

```bash
# Check single monitoring container health
sudo docker compose ps monitoring

# Inspect collector logs inside zomato-monitoring
sudo docker compose logs --tail=50 monitoring

# Query RedisTimeSeries inside the monitoring container
sudo docker compose exec monitoring redis-cli TS.INFO zomato:jobs:queued
sudo docker compose exec monitoring redis-cli TS.GET zomato:jobs:queued
sudo docker compose exec monitoring redis-cli TS.QUERYINDEX metric=batches_by_status
```

Open Grafana at `http://localhost:3000` and open **Dashboards -> Zomato Scraper**.

For detailed operational notes, see [monitoring/README.md](monitoring/README.md).
