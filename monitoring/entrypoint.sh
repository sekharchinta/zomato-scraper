#!/usr/bin/env bash
set -euo pipefail

REDIS_PID=""
GRAFANA_PID=""
COLLECTOR_PID=""

cleanup() {
    set +e
    if [ -n "${COLLECTOR_PID}" ] && kill -0 "${COLLECTOR_PID}" 2>/dev/null; then
        kill -TERM "${COLLECTOR_PID}" 2>/dev/null || true
    fi
    if [ -n "${GRAFANA_PID}" ] && kill -0 "${GRAFANA_PID}" 2>/dev/null; then
        kill -TERM "${GRAFANA_PID}" 2>/dev/null || true
    fi
    if [ -n "${REDIS_PID}" ] && kill -0 "${REDIS_PID}" 2>/dev/null; then
        redis-cli -h 127.0.0.1 -p 6379 shutdown nosave 2>/dev/null || kill -TERM "${REDIS_PID}" 2>/dev/null || true
    fi
    wait || true
}

trap cleanup SIGTERM SIGINT

mkdir -p /data /var/lib/grafana /var/lib/grafana/plugins /var/log/grafana
chown -R redis:redis /data

# Ensure redis-datasource plugin is present even when /var/lib/grafana is a pre-existing volume.
if [ -d /usr/share/grafana/plugins-bundled/redis-datasource ] && [ ! -d /var/lib/grafana/plugins/redis-datasource ]; then
    cp -a /usr/share/grafana/plugins-bundled/redis-datasource /var/lib/grafana/plugins/redis-datasource
fi
chown grafana:grafana /var/lib/grafana
find /var/lib/grafana -maxdepth 1 -mindepth 1 ! -name dashboards -exec chown -R grafana:grafana {} +
chown -R grafana:grafana /var/log/grafana

# 1. Start RedisTimeSeries internally on 127.0.0.1:6379 (and container network if needed)
REDIS_MODULE_ARGS=()
if [ -f /usr/local/lib/redis/modules/redistimeseries.so ]; then
    REDIS_MODULE_ARGS+=(--loadmodule /usr/local/lib/redis/modules/redistimeseries.so)
fi
setpriv --reuid=redis --regid=redis --clear-groups redis-server \
    "${REDIS_MODULE_ARGS[@]}" \
    --dir /data \
    --appendonly yes \
    --appendfsync everysec \
    --maxmemory-policy noeviction \
    --bind 127.0.0.1 \
    --port 6379 &
REDIS_PID=$!

for _ in $(seq 1 30); do
    if redis-cli -h 127.0.0.1 -p 6379 ping >/dev/null 2>&1; then
        break
    fi
    sleep 0.5
done

if ! redis-cli -h 127.0.0.1 -p 6379 ping >/dev/null 2>&1; then
    echo "RedisTimeSeries failed to start" >&2
    cleanup
    exit 1
fi

# 2. Start Grafana
setpriv --reuid=grafana --regid=grafana --clear-groups /usr/share/grafana/bin/grafana server \
    --homepath=/usr/share/grafana \
    --config=/etc/grafana/grafana.ini \
    --packaging=deb \
    cfg:default.paths.data=/var/lib/grafana \
    cfg:default.paths.logs=/var/log/grafana \
    cfg:default.paths.plugins=/var/lib/grafana/plugins \
    cfg:default.paths.provisioning=/etc/grafana/provisioning &
GRAFANA_PID=$!

for _ in $(seq 1 60); do
    if curl -fsS http://127.0.0.1:3000/api/health >/dev/null 2>&1; then
        break
    fi
    sleep 0.5
done

# One-time migration for pre-existing Grafana volumes (remove old Prometheus datasource,
# point RedisTimeSeries to 127.0.0.1:6379, and let provisioned dashboards own their UIDs).
/opt/monitoring-venv/bin/python - <<'PYEOF' || true
import base64
import json
import os
import urllib.error
import urllib.request

user = os.getenv("GF_SECURITY_ADMIN_USER", "admin")
password = os.getenv("GF_SECURITY_ADMIN_PASSWORD", "")
if not password:
    raise SystemExit(0)

auth = base64.b64encode(f"{user}:{password}".encode()).decode()
base_url = "http://127.0.0.1:3000"

def req(method, path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Authorization": f"Basic {auth}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    r = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    with urllib.request.urlopen(r, timeout=5) as resp:
        raw = resp.read().decode()
        return json.loads(raw) if raw else {}

try:
    req("DELETE", "/api/datasources/uid/prometheus")
except Exception:
    pass

try:
    ds = req("GET", "/api/datasources/uid/eg68ent00tblsb")
    if ds.get("url") not in ("redis://127.0.0.1:6379", "127.0.0.1:6379") or not ds.get("isDefault"):
        ds["url"] = "redis://127.0.0.1:6379"
        ds["isDefault"] = True
        ds["jsonData"] = {
            "client": "standalone",
            "poolSize": 5,
            "timeout": 10,
            "pingInterval": 0,
            "pipelineWindow": 0,
        }
        req("PUT", f"/api/datasources/{ds['id']}", ds)
except Exception:
    pass

try:
    job_dash = req("GET", "/api/dashboards/uid/4ef26941-2141-47dd-bf74-f641b66c2375")
    if not job_dash.get("meta", {}).get("provisioned", False):
        req("DELETE", "/api/dashboards/uid/4ef26941-2141-47dd-bf74-f641b66c2375")
        req("POST", "/api/admin/provisioning/dashboards/reload", {})
except Exception:
    pass
PYEOF

# 3. Start unified RedisTimeSeries collector
/opt/monitoring-venv/bin/python -u /opt/monitoring/collector.py &
COLLECTOR_PID=$!

# Supervise all three processes: if any exits, exit cleanly so Docker restarts the container.
wait -n "${REDIS_PID}" "${GRAFANA_PID}" "${COLLECTOR_PID}"
EXIT_CODE=$?
cleanup
exit "${EXIT_CODE}"
