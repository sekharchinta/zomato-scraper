FROM redis:8.2-bookworm

ARG GRAFANA_VERSION=12.1.0

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    GF_PATHS_HOME=/usr/share/grafana \
    GF_PATHS_CONFIG=/etc/grafana/grafana.ini \
    GF_PATHS_DATA=/var/lib/grafana \
    GF_PATHS_LOGS=/var/log/grafana \
    GF_PATHS_PLUGINS=/var/lib/grafana/plugins \
    GF_PATHS_PROVISIONING=/etc/grafana/provisioning

RUN apt-get update && apt-get install -y --no-install-recommends \
    adduser \
    ca-certificates \
    curl \
    libfontconfig1 \
    musl \
    python3 \
    python3-venv \
 && arch="$(dpkg --print-architecture)" \
 && curl -fsSL "https://dl.grafana.com/oss/release/grafana_${GRAFANA_VERSION}_${arch}.deb" -o /tmp/grafana.deb \
 && apt-get install -y --no-install-recommends /tmp/grafana.deb \
 && rm -f /tmp/grafana.deb \
 && rm -rf /var/lib/apt/lists/*

# Install Redis datasource plugin outside /var/lib/grafana so volume mounts do not shadow it.
RUN mkdir -p /usr/share/grafana/plugins-bundled \
 && cd /usr/share/grafana \
 && /usr/share/grafana/bin/grafana cli --homepath /usr/share/grafana --pluginsDir /usr/share/grafana/plugins-bundled plugins install redis-datasource

# Install unified Python collector into an isolated virtualenv.
WORKDIR /opt/monitoring
COPY redis-timeseries-collector/requirements.txt ./requirements.txt
RUN python3 -m venv /opt/monitoring-venv \
 && /opt/monitoring-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/monitoring-venv/bin/pip install --no-cache-dir -r ./requirements.txt

COPY redis-timeseries-collector/collector.py ./collector.py
COPY entrypoint.sh /usr/local/bin/monitoring-entrypoint.sh
RUN chmod +x /usr/local/bin/monitoring-entrypoint.sh

EXPOSE 3000 6379

ENTRYPOINT ["/usr/local/bin/monitoring-entrypoint.sh"]
