# Stage 1: Build React SPA into frontend/dist
FROM node:20-slim AS frontend-build
WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund && test -x node_modules/.bin/vite
COPY frontend/ ./
RUN npm run build

# Stage 2: Python 3.12 Backend + Workers + Compiled SPA
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Kolkata

WORKDIR /app/backend

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    postgresql-client \
    procps \
    curl \
    tzdata \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --upgrade pip && pip install -r /tmp/requirements.txt

COPY backend/ /app/backend/
COPY worker/ /app/worker/
COPY --from=frontend-build /app/frontend/dist /app/frontend/dist

EXPOSE 8000 5555
CMD ["python", "manage.py", "runserver", "0.0.0.0:8000"]
