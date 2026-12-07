"""Unified RedisTimeSeries collector for Zomato Scraper (no Prometheus required)."""

from __future__ import annotations

import http.client
import json
import logging
import os
import re
import signal
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple

import redis
import requests

LOG = logging.getLogger("zomato.metrics_collector")

BATCH_STATUSES = (
    "queued",
    "in_progress",
    "processing_restaurants",
    "completed",
    "failed",
    "terminated",
)

JOB_STAGES = (
    "pending",
    "queued",
    "processing_details",
    "details_failed",
    "details_done",
    "processing_reviews",
    "reviews_failed",
    "completed",
    "failed_all_retries",
    "terminated",
)

WORKER_ROLES = ("extraction", "restaurant", "scheduler")

CELERY_QUEUES = (
    "zomato",
    "zomato_extraction",
    "zomato_scheduler",
    "zomato_failed",
)

CELERY_EVENT_TYPES = (
    "task-sent",
    "task-received",
    "task-started",
    "task-succeeded",
    "task-failed",
    "task-retried",
)

PROM_METRIC_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?|[+-]?Inf|NaN)(?:\s+\d+)?$"
)
PROM_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


def env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


@dataclass
class CollectorConfig:
    metrics_redis_host: str = os.getenv("METRICS_REDIS_HOST", "127.0.0.1")
    metrics_redis_port: int = env_int("METRICS_REDIS_PORT", 6379)
    metrics_redis_db: int = env_int("METRICS_REDIS_DB", 0)
    retention_ms: int = env_int("METRICS_RETENTION_MS", 2_592_000_000)
    interval_seconds: int = env_int("METRICS_INTERVAL_SECONDS", 15)
    http_timeout_seconds: int = env_int("METRICS_HTTP_TIMEOUT_SECONDS", 10)
    django_metrics_url: str = os.getenv(
        "DJANGO_METRICS_URL",
        "http://backend:8000/internal/metrics/redis-timeseries/",
    )
    django_metrics_secret: str = os.getenv("DJANGO_METRICS_SECRET", "")
    flower_metrics_url: str = os.getenv("FLOWER_METRICS_URL", "http://flower:5555/metrics")
    app_redis_host: str = os.getenv("APP_REDIS_HOST", "redis")
    app_redis_port: int = env_int("APP_REDIS_PORT", 6379)
    app_redis_db: int = env_int("APP_REDIS_DB", 3)
    app_redis_password: str = os.getenv("APP_REDIS_PASSWORD", "")
    docker_socket_path: str = os.getenv("DOCKER_SOCKET_PATH", "/var/run/docker.sock")
    docker_container_prefix: str = os.getenv("DOCKER_CONTAINER_PREFIX", "zomato-")


@dataclass
class Sample:
    key: str
    value: float
    labels: Dict[str, str]


@dataclass
class CollectorState:
    ensured_keys: set[str] = field(default_factory=set)
    prev_cpu_idle: Optional[int] = None
    prev_cpu_total: Optional[int] = None
    prev_flower_events: Dict[str, float] = field(default_factory=dict)
    prev_flower_events_ts: Optional[float] = None
    prev_runtime_buckets: Dict[float, float] = field(default_factory=dict)
    prev_runtime_sum: Optional[float] = None
    prev_runtime_count: Optional[float] = None
    prev_django_completed: Optional[float] = None
    docker_warned: bool = False


class UnixHTTPConnection(http.client.HTTPConnection):
    """HTTP client communicating over a local Unix domain socket."""

    def __init__(self, socket_path: str, timeout: int = 5):
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def parse_prometheus_text(text: str) -> List[Tuple[str, Dict[str, str], float]]:
    """Parse Prometheus text exposition lines into `(name, labels, value)` tuples."""
    results: List[Tuple[str, Dict[str, str], float]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = PROM_METRIC_RE.match(line)
        if not match:
            continue
        name, raw_labels, raw_value = match.groups()
        try:
            val = float(raw_value)
        except ValueError:
            continue
        if val != val:  # NaN
            continue
        labels: Dict[str, str] = {}
        if raw_labels:
            for l_match in PROM_LABEL_RE.finditer(raw_labels):
                k, v = l_match.groups()
                labels[k] = v.replace('\\"', '"').replace("\\\\", "\\")
        results.append((name, labels, val))
    return results


def classify_worker_role(worker_name: str) -> str:
    lowered = (worker_name or "").lower()
    for role in WORKER_ROLES:
        if role in lowered:
            return role
    return "other"


def compute_histogram_quantile(
    quantile: float,
    buckets: Dict[float, float],
    total_count: float,
) -> float:
    """Compute linear-interpolated quantile from cumulative Prometheus histogram buckets."""
    if total_count <= 0 or not buckets:
        return 0.0
    target = quantile * total_count
    sorted_bounds = sorted(b for b in buckets.keys() if b != float("inf"))
    if not sorted_bounds:
        return 0.0

    prev_bound = 0.0
    prev_count = 0.0
    for bound in sorted_bounds:
        count = buckets[bound]
        if count >= target:
            bucket_delta = count - prev_count
            if bucket_delta <= 0:
                return bound
            fraction = (target - prev_count) / bucket_delta
            return prev_bound + fraction * (bound - prev_bound)
        prev_bound = bound
        prev_count = count
    return sorted_bounds[-1]


def parse_proc_meminfo(content: str) -> Tuple[float, float]:
    """Return `(mem_available_bytes, mem_used_percent)` from `/proc/meminfo`."""
    values_kb: Dict[str, int] = {}
    for line in content.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0].endswith(":"):
            key = parts[0][:-1]
            try:
                values_kb[key] = int(parts[1])
            except ValueError:
                continue
    total_kb = values_kb.get("MemTotal", 0)
    avail_kb = values_kb.get("MemAvailable", values_kb.get("MemFree", 0))
    if total_kb <= 0:
        return 0.0, 0.0
    used_pct = max(0.0, min(100.0, ((total_kb - avail_kb) / total_kb) * 100.0))
    return float(avail_kb * 1024), round(used_pct, 2)


def parse_proc_stat_cpu(content: str) -> Tuple[Optional[int], Optional[int]]:
    """Return `(idle_ticks, total_ticks)` from the aggregate `cpu` line in `/proc/stat`."""
    for line in content.splitlines():
        if line.startswith("cpu "):
            parts = line.split()[1:]
            ticks = [int(p) for p in parts[:8] if p.isdigit()]
            if len(ticks) >= 4:
                idle = ticks[3] + (ticks[4] if len(ticks) > 4 else 0)
                total = sum(ticks)
                return idle, total
    return None, None


def compute_docker_container_metrics(stats: Dict[str, Any]) -> Tuple[float, int]:
    """Return `(cpu_percent, memory_working_set_bytes)` from Docker `/stats` JSON."""
    cpu_stats = stats.get("cpu_stats") or {}
    precpu_stats = stats.get("precpu_stats") or {}
    cpu_usage = cpu_stats.get("cpu_usage") or {}
    precpu_usage = precpu_stats.get("cpu_usage") or {}

    cpu_delta = float(cpu_usage.get("total_usage", 0) - precpu_usage.get("total_usage", 0))
    system_delta = float(cpu_stats.get("system_cpu_usage", 0) - precpu_stats.get("system_cpu_usage", 0))
    online_cpus = cpu_stats.get("online_cpus") or len(cpu_usage.get("percpu_usage") or []) or 1

    cpu_pct = 0.0
    if system_delta > 0 and cpu_delta > 0:
        cpu_pct = (cpu_delta / system_delta) * float(online_cpus) * 100.0

    mem_stats = stats.get("memory_stats") or {}
    usage = int(mem_stats.get("usage", 0) or 0)
    stat_map = mem_stats.get("stats") or {}
    inactive_file = int(
        stat_map.get("inactive_file")
        or stat_map.get("total_inactive_file")
        or 0
    )
    working_set = max(0, usage - inactive_file)
    return round(cpu_pct, 2), working_set


def sanitize_slug(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_]+", "_", name.strip("/")).strip("_").lower() or "unknown"


def collect_django_samples(cfg: CollectorConfig, state: Optional[CollectorState] = None) -> List[Sample]:
    """Collect job, batch, aggregate totals, and PostgreSQL metrics from Django."""
    if not cfg.django_metrics_secret:
        raise RuntimeError("DJANGO_METRICS_SECRET is not configured")

    response = requests.get(
        cfg.django_metrics_url,
        headers={"X-Internal-Metrics-Secret": cfg.django_metrics_secret},
        timeout=cfg.http_timeout_seconds,
    )
    response.raise_for_status()
    payload = response.json()

    samples: List[Sample] = []

    # Existing Phase-1 keys (kept identical for Zomato - Job Monitoring dashboard)
    phase1_map = {
        "queued": "zomato:jobs:queued",
        "completed": "zomato:jobs:completed",
        "failed": "zomato:jobs:failed",
    }
    for status, key in phase1_map.items():
        val = payload.get(status, 0)
        samples.append(
            Sample(
                key=key,
                value=float(val if isinstance(val, (int, float)) else 0),
                labels={"metric": "restaurant_jobs", "status": status, "source": "django_postgres"},
            )
        )

    completed_raw = payload.get("completed", 0)
    completed_total = float(completed_raw if isinstance(completed_raw, (int, float)) else 0)
    if state is None or state.prev_django_completed is None:
        completed_interval = 0.0
    elif completed_total >= state.prev_django_completed:
        completed_interval = max(0.0, completed_total - state.prev_django_completed)
    else:
        completed_interval = max(0.0, completed_total)
    if state is not None:
        state.prev_django_completed = completed_total

    samples.append(
        Sample(
            key="zomato:jobs:completed:interval",
            value=completed_interval,
            labels={"metric": "restaurant_jobs_interval", "status": "completed", "source": "django_postgres"},
        )
    )

    batches_by_status = payload.get("batches_by_status") or {}
    for status in BATCH_STATUSES:
        samples.append(
            Sample(
                key=f"zomato:batches:status:{status}",
                value=float(batches_by_status.get(status, 0) or 0),
                labels={"metric": "batches_by_status", "status": status, "source": "django_postgres"},
            )
        )

    jobs_by_stage = payload.get("jobs_by_stage") or {}
    for stage in JOB_STAGES:
        samples.append(
            Sample(
                key=f"zomato:jobs:stage:{stage}",
                value=float(jobs_by_stage.get(stage, 0) or 0),
                labels={"metric": "jobs_by_stage", "stage": stage, "source": "django_postgres"},
            )
        )

    totals = payload.get("totals") or {}
    total_keys = (
        ("batches", "zomato:overview:batches_total"),
        ("restaurants_discovered", "zomato:overview:restaurants_discovered"),
        ("restaurants_stored", "zomato:overview:restaurants_stored"),
        ("details_scraped", "zomato:overview:details_scraped"),
        ("reviews_scraped", "zomato:overview:reviews_scraped"),
        ("job_retries", "zomato:overview:job_retries"),
        ("oldest_active_batch_age_seconds", "zomato:overview:oldest_active_batch_age_seconds"),
    )
    for field_name, key in total_keys:
        samples.append(
            Sample(
                key=key,
                value=float(totals.get(field_name, 0) or 0),
                labels={"metric": "overview_totals", "kind": field_name, "source": "django_postgres"},
            )
        )

    pg = payload.get("postgres") or {}
    for field_name in ("connections_total", "connections_active", "db_size_bytes"):
        samples.append(
            Sample(
                key=f"zomato:infra:postgres:{field_name}",
                value=float(pg.get(field_name, 0) or 0),
                labels={"metric": "postgres", "kind": field_name, "source": "django_postgres"},
            )
        )

    return samples


def collect_flower_samples(cfg: CollectorConfig, state: CollectorState, now_mono: float) -> List[Sample]:
    """Collect Celery worker and task metrics from Flower `/metrics` without Prometheus."""
    response = requests.get(cfg.flower_metrics_url, timeout=cfg.http_timeout_seconds)
    response.raise_for_status()
    parsed = parse_prometheus_text(response.text)

    online_by_role: Dict[str, float] = {role: 0.0 for role in WORKER_ROLES}
    executing_by_role: Dict[str, float] = {role: 0.0 for role in WORKER_ROLES}
    online_total = 0.0
    executing_total = 0.0

    event_totals: Dict[str, float] = {ev: 0.0 for ev in CELERY_EVENT_TYPES}
    runtime_buckets: Dict[float, float] = {}
    runtime_sum = 0.0
    runtime_count = 0.0

    for name, labels, val in parsed:
        if name == "flower_worker_online":
            online_total += val
            role = classify_worker_role(labels.get("worker", ""))
            if role in online_by_role:
                online_by_role[role] += val
        elif name == "flower_worker_number_of_currently_executing_tasks":
            executing_total += val
            role = classify_worker_role(labels.get("worker", ""))
            if role in executing_by_role:
                executing_by_role[role] += val
        elif name == "flower_events_total":
            ev_type = labels.get("type", "")
            if ev_type in event_totals:
                event_totals[ev_type] += val
        elif name == "flower_task_runtime_seconds_bucket":
            le_raw = labels.get("le", "")
            try:
                bound = float("inf") if le_raw == "+Inf" else float(le_raw)
                runtime_buckets[bound] = runtime_buckets.get(bound, 0.0) + val
            except ValueError:
                pass
        elif name == "flower_task_runtime_seconds_sum":
            runtime_sum += val
        elif name == "flower_task_runtime_seconds_count":
            runtime_count += val

    samples: List[Sample] = [
        Sample(
            key="zomato:celery:workers:online:total",
            value=online_total,
            labels={"metric": "celery_workers_online", "role": "total", "source": "flower"},
        ),
        Sample(
            key="zomato:celery:executing:total",
            value=executing_total,
            labels={"metric": "celery_executing_tasks", "role": "total", "source": "flower"},
        ),
    ]

    for role in WORKER_ROLES:
        samples.append(
            Sample(
                key=f"zomato:celery:workers:online:{role}",
                value=online_by_role[role],
                labels={"metric": "celery_workers_online", "role": role, "source": "flower"},
            )
        )
        samples.append(
            Sample(
                key=f"zomato:celery:executing:{role}",
                value=executing_by_role[role],
                labels={"metric": "celery_executing_tasks", "role": role, "source": "flower"},
            )
        )

    elapsed = (
        max(1.0, now_mono - state.prev_flower_events_ts)
        if state.prev_flower_events_ts is not None
        else float(cfg.interval_seconds)
    )
    for ev_type in CELERY_EVENT_TYPES:
        cur = event_totals[ev_type]
        if state.prev_flower_events_ts is None:
            rate = 0.0
        else:
            prev = state.prev_flower_events.get(ev_type, 0.0)
            delta = (cur - prev) if cur >= prev else cur
            rate = max(0.0, delta / elapsed)
        slug = ev_type.replace("-", "_")
        samples.append(
            Sample(
                key=f"zomato:celery:events:rate:{slug}",
                value=round(rate, 4),
                labels={"metric": "celery_event_rate", "event": ev_type, "source": "flower"},
            )
        )
    state.prev_flower_events = event_totals
    state.prev_flower_events_ts = now_mono

    # Task runtime avg & p95 (interval delta when tasks ran, else cumulative fallback)
    avg_runtime = 0.0
    p95_runtime = 0.0
    if state.prev_runtime_count is not None and runtime_count > state.prev_runtime_count:
        d_count = runtime_count - state.prev_runtime_count
        d_sum = max(0.0, runtime_sum - (state.prev_runtime_sum or 0.0))
        d_buckets = {
            b: max(0.0, v - state.prev_runtime_buckets.get(b, 0.0))
            for b, v in runtime_buckets.items()
        }
        avg_runtime = d_sum / d_count
        p95_runtime = compute_histogram_quantile(0.95, d_buckets, d_count)
    elif runtime_count > 0:
        avg_runtime = runtime_sum / runtime_count
        p95_runtime = compute_histogram_quantile(0.95, runtime_buckets, runtime_count)

    state.prev_runtime_buckets = runtime_buckets
    state.prev_runtime_sum = runtime_sum
    state.prev_runtime_count = runtime_count

    samples.append(
        Sample(
            key="zomato:celery:runtime:avg_seconds",
            value=round(avg_runtime, 4),
            labels={"metric": "celery_task_runtime", "stat": "avg", "source": "flower"},
        )
    )
    samples.append(
        Sample(
            key="zomato:celery:runtime:p95_seconds",
            value=round(p95_runtime, 4),
            labels={"metric": "celery_task_runtime", "stat": "p95", "source": "flower"},
        )
    )
    return samples


def collect_app_redis_samples(cfg: CollectorConfig) -> List[Sample]:
    """Collect Celery broker queue depths and app Redis server metrics."""
    kwargs: Dict[str, Any] = {
        "host": cfg.app_redis_host,
        "port": cfg.app_redis_port,
        "db": cfg.app_redis_db,
        "decode_responses": True,
        "socket_connect_timeout": 4,
        "socket_timeout": 4,
    }
    if cfg.app_redis_password:
        kwargs["password"] = cfg.app_redis_password

    client = redis.Redis(**kwargs)
    try:
        samples: List[Sample] = []
        for q_name in CELERY_QUEUES:
            samples.append(
                Sample(
                    key=f"zomato:celery:queue:{q_name}",
                    value=float(client.llen(q_name)),
                    labels={"metric": "celery_queue_depth", "queue": q_name, "source": "app_redis"},
                )
            )

        info = client.info()
        hits = float(info.get("keyspace_hits", 0) or 0)
        misses = float(info.get("keyspace_misses", 0) or 0)
        hit_rate = (hits / (hits + misses) * 100.0) if (hits + misses) > 0 else 100.0

        samples.extend(
            [
                Sample(
                    key="zomato:infra:redis:memory_used_bytes",
                    value=float(info.get("used_memory", 0) or 0),
                    labels={"metric": "app_redis", "kind": "memory_used_bytes", "source": "app_redis"},
                ),
                Sample(
                    key="zomato:infra:redis:connected_clients",
                    value=float(info.get("connected_clients", 0) or 0),
                    labels={"metric": "app_redis", "kind": "connected_clients", "source": "app_redis"},
                ),
                Sample(
                    key="zomato:infra:redis:ops_per_sec",
                    value=float(info.get("instantaneous_ops_per_sec", 0) or 0),
                    labels={"metric": "app_redis", "kind": "ops_per_sec", "source": "app_redis"},
                ),
                Sample(
                    key="zomato:infra:redis:hit_rate_percent",
                    value=round(hit_rate, 2),
                    labels={"metric": "app_redis", "kind": "hit_rate_percent", "source": "app_redis"},
                ),
            ]
        )
        return samples
    finally:
        client.close()


def collect_metrics_redis_samples(ts_client: redis.Redis) -> List[Sample]:
    info = ts_client.info("memory")
    return [
        Sample(
            key="zomato:infra:metrics_redis:memory_used_bytes",
            value=float(info.get("used_memory", 0) or 0),
            labels={"metric": "metrics_redis", "kind": "memory_used_bytes", "source": "metrics_redis"},
        )
    ]


def collect_host_samples(state: CollectorState) -> List[Sample]:
    """Collect host CPU busy %, available memory, and 1m load from `/proc`."""
    samples: List[Sample] = []

    with open("/proc/meminfo", "r", encoding="utf-8") as fh:
        avail_bytes, used_pct = parse_proc_meminfo(fh.read())
    samples.append(
        Sample(
            key="zomato:infra:host:memory_available_bytes",
            value=avail_bytes,
            labels={"metric": "host", "kind": "memory_available_bytes", "source": "procfs"},
        )
    )
    samples.append(
        Sample(
            key="zomato:infra:host:memory_used_percent",
            value=used_pct,
            labels={"metric": "host", "kind": "memory_used_percent", "source": "procfs"},
        )
    )

    with open("/proc/stat", "r", encoding="utf-8") as fh:
        idle, total = parse_proc_stat_cpu(fh.read())
    cpu_busy_pct = 0.0
    if idle is not None and total is not None:
        if state.prev_cpu_idle is not None and state.prev_cpu_total is not None:
            d_idle = idle - state.prev_cpu_idle
            d_total = total - state.prev_cpu_total
            if d_total > 0:
                cpu_busy_pct = max(0.0, min(100.0, (1.0 - (d_idle / d_total)) * 100.0))
        state.prev_cpu_idle = idle
        state.prev_cpu_total = total
    samples.append(
        Sample(
            key="zomato:infra:host:cpu_busy_percent",
            value=round(cpu_busy_pct, 2),
            labels={"metric": "host", "kind": "cpu_busy_percent", "source": "procfs"},
        )
    )

    with open("/proc/loadavg", "r", encoding="utf-8") as fh:
        load1 = float(fh.read().split()[0])
    samples.append(
        Sample(
            key="zomato:infra:host:load1",
            value=load1,
            labels={"metric": "host", "kind": "load1", "source": "procfs"},
        )
    )
    return samples


def _docker_get_json(socket_path: str, path: str, timeout: int = 5) -> Any:
    conn = UnixHTTPConnection(socket_path, timeout=timeout)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        body = resp.read()
        if resp.status >= 400:
            raise RuntimeError(f"Docker API {path} failed with status {resp.status}")
        return json.loads(body.decode("utf-8"))
    finally:
        conn.close()


def collect_docker_samples(cfg: CollectorConfig, state: CollectorState) -> List[Sample]:
    """Collect per-container CPU % and memory working set via Docker Engine Unix socket."""
    if not cfg.docker_socket_path or not os.path.exists(cfg.docker_socket_path):
        if not state.docker_warned:
            LOG.info("Docker socket %s not present; skipping container stats", cfg.docker_socket_path)
            state.docker_warned = True
        return []

    try:
        containers = _docker_get_json(cfg.docker_socket_path, "/containers/json", timeout=5)
    except Exception as exc:
        if not state.docker_warned:
            LOG.warning("Unable to query Docker socket %s: %s", cfg.docker_socket_path, exc)
            state.docker_warned = True
        return []

    targets: List[Tuple[str, str]] = []
    prefix = cfg.docker_container_prefix
    for item in containers:
        names = item.get("Names") or []
        raw_name = names[0].lstrip("/") if names else item.get("Id", "")[:12]
        if prefix and not raw_name.startswith(prefix):
            continue
        targets.append((item["Id"], raw_name))

    if not targets:
        return []

    def fetch_one(target: Tuple[str, str]) -> Optional[Tuple[str, float, int]]:
        cid, cname = target
        try:
            stats = _docker_get_json(cfg.docker_socket_path, f"/containers/{cid}/stats?stream=false", timeout=5)
            cpu_pct, mem_bytes = compute_docker_container_metrics(stats)
            return cname, cpu_pct, mem_bytes
        except Exception as exc:
            LOG.debug("Failed stats for container %s: %s", cname, exc)
            return None

    samples: List[Sample] = []
    with ThreadPoolExecutor(max_workers=min(8, len(targets))) as pool:
        for res in pool.map(fetch_one, targets):
            if res is None:
                continue
            cname, cpu_pct, mem_bytes = res
            slug = sanitize_slug(cname)
            samples.append(
                Sample(
                    key=f"zomato:infra:container:cpu_percent:{slug}",
                    value=cpu_pct,
                    labels={"metric": "container_cpu_percent", "container": cname, "source": "docker_socket"},
                )
            )
            samples.append(
                Sample(
                    key=f"zomato:infra:container:memory_bytes:{slug}",
                    value=float(mem_bytes),
                    labels={"metric": "container_memory_bytes", "container": cname, "source": "docker_socket"},
                )
            )
    return samples


def connect_metrics_redis(cfg: CollectorConfig) -> redis.Redis:
    client = redis.Redis(
        host=cfg.metrics_redis_host,
        port=cfg.metrics_redis_port,
        db=cfg.metrics_redis_db,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
        health_check_interval=30,
    )
    client.ping()
    return client


def ensure_series(client: redis.Redis, samples: Iterable[Sample], cfg: CollectorConfig, state: CollectorState) -> None:
    """Create missing RedisTimeSeries keys once with retention and labels."""
    for sample in samples:
        if sample.key in state.ensured_keys:
            continue
        try:
            client.execute_command(
                "TS.CREATE",
                sample.key,
                "RETENTION",
                cfg.retention_ms,
                "DUPLICATE_POLICY",
                "LAST",
                "LABELS",
                *[part for pair in sample.labels.items() for part in pair],
            )
            state.ensured_keys.add(sample.key)
        except redis.ResponseError as exc:
            msg = str(exc).lower()
            if "already exists" in msg:
                state.ensured_keys.add(sample.key)
                continue
            if "unknown command" in msg or "unknown subcommand" in msg:
                raise RuntimeError(
                    "RedisTimeSeries commands are unavailable. "
                    "Check that Redis 8+ with RedisTimeSeries is running."
                ) from exc
            raise


def write_samples(client: redis.Redis, samples: List[Sample], timestamp_ms: Optional[int] = None) -> None:
    if not samples:
        return
    ts_ms = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
    args: List[Any] = []
    for sample in samples:
        args.extend((sample.key, ts_ms, sample.value))
    client.execute_command("TS.MADD", *args)


def collect_all_samples(
    cfg: CollectorConfig,
    state: CollectorState,
    ts_client: redis.Redis,
    now_mono: Optional[float] = None,
) -> List[Sample]:
    """Run all collectors independently so one transient source outage does not block others."""
    mono = now_mono if now_mono is not None else time.monotonic()
    samples: List[Sample] = []

    for label, fn in (
        ("django", lambda: collect_django_samples(cfg, state)),
        ("flower", lambda: collect_flower_samples(cfg, state, mono)),
        ("app_redis", lambda: collect_app_redis_samples(cfg)),
        ("metrics_redis", lambda: collect_metrics_redis_samples(ts_client)),
        ("host", lambda: collect_host_samples(state)),
        ("docker", lambda: collect_docker_samples(cfg, state)),
    ):
        try:
            samples.extend(fn())
        except Exception as exc:
            LOG.warning("Source %s collection failed: %s", label, exc)

    return samples


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    cfg = CollectorConfig()
    if cfg.interval_seconds < 5:
        raise ValueError("METRICS_INTERVAL_SECONDS must be at least 5 seconds")

    running = True

    def stop(signum, _frame):
        nonlocal running
        LOG.info("Received signal %s; stopping collector", signum)
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    state = CollectorState()
    ts_client: Optional[redis.Redis] = None

    while running:
        try:
            if ts_client is None:
                ts_client = connect_metrics_redis(cfg)
                LOG.info(
                    "Connected to RedisTimeSeries at %s:%s",
                    cfg.metrics_redis_host,
                    cfg.metrics_redis_port,
                )

            samples = collect_all_samples(cfg, state, ts_client)
            if samples:
                ensure_series(ts_client, samples, cfg, state)
                write_samples(ts_client, samples)
                LOG.info("Stored %d RedisTimeSeries samples", len(samples))

        except Exception:
            LOG.exception("Metrics collection cycle failed; will retry next interval")
            if ts_client is not None:
                ts_client.close()
            ts_client = None
            state.ensured_keys.clear()

        deadline = time.monotonic() + cfg.interval_seconds
        while running and time.monotonic() < deadline:
            time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))

    if ts_client is not None:
        ts_client.close()
    LOG.info("Metrics collector stopped")


if __name__ == "__main__":
    main()
