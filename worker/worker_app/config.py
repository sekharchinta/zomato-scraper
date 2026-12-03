"""
worker_app/config.py
Minimal standalone Celery worker configuration (Redis broker/result + backend callback URL).
Zero Django, psycopg2, scraping, or parsing logic.
"""

import os
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import quote

WORKER_DIR = Path(__file__).resolve().parent.parent
ROOT_DIR = WORKER_DIR.parent

SINGLE_QUEUE_NAME = os.getenv("SINGLE_QUEUE_NAME", "zomato")
CELERY_EXTRACTION_QUEUE = "zomato_extraction"
CELERY_SCHEDULER_QUEUE = "zomato_scheduler"
MAX_JOB_RETRIES = 3


def load_env(env_path: Optional[Path] = None, override: bool = False) -> Dict[str, str]:
    if env_path is None:
        candidates = [WORKER_DIR / ".env", ROOT_DIR / ".env"]
        env_path = next((p for p in candidates if p.exists()), WORKER_DIR / ".env")

    env_vars: Dict[str, str] = {}
    if not env_path.exists():
        return env_vars

    with env_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip("\"'")
            env_vars[key] = val
            if override or key not in os.environ:
                os.environ[key] = val
    return env_vars


load_env(override=False)

TIME_ZONE = os.getenv("TIME_ZONE", "Asia/Kolkata")


def get_celery_urls() -> Dict[str, str]:
    host = os.getenv("REDIS_HOST", "127.0.0.1")
    port = int(os.getenv("REDIS_PORT", "6379"))
    password = os.getenv("REDIS_PASSWORD") or ""
    broker_db = int(os.getenv("CELERY_REDIS_DB", "3"))
    result_db = int(os.getenv("CELERY_RESULT_REDIS_DB", "4"))
    auth = f":{quote(password, safe='')}@" if password else ""
    base = f"redis://{auth}{host}:{port}"
    return {
        "broker_url": os.getenv("CELERY_BROKER_URL", f"{base}/{broker_db}"),
        "result_backend": os.getenv("CELERY_RESULT_BACKEND", f"{base}/{result_db}"),
    }


def get_backend_callback_config() -> Dict[str, Any]:
    return {
        "base_url": str(os.getenv("BACKEND_INTERNAL_URL", "http://127.0.0.1:8000")).rstrip("/"),
        "secret": str(os.getenv("WORKER_INTERNAL_SECRET", "")).strip(),
        "timeout": int(os.getenv("WORKER_BACKEND_TIMEOUT", "600")),
        "require_tls": str(os.getenv("WORKER_REQUIRE_TLS", "false")).strip().lower() in ("1", "true", "yes", "on"),
    }


def get_max_retries() -> int:
    try:
        return int(os.getenv("CELERY_TASK_MAX_RETRIES", str(MAX_JOB_RETRIES)))
    except (TypeError, ValueError):
        return MAX_JOB_RETRIES
