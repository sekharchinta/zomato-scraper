"""
worker_app/tasks.py
Pure Celery task queue workers: pull jobs from Redis queues and delegate execution to backend API.
All scraping, parsing, fair-feeding, recovery, and PostgreSQL persistence live in backend/.
"""

import logging
from typing import Any, Dict, List, Optional

import requests

from worker_app.celery_app import celery_app
from worker_app.config import get_backend_callback_config, get_max_retries
from decimal import Decimal
from datetime import date, datetime
from uuid import UUID

logger = logging.getLogger("worker.tasks")
MAX_JOB_RETRIES = get_max_retries()

def _json_safe(value):
    """
    Recursively convert Python values into JSON-compatible values.
    Keep Decimal values numeric, rather than converting them to strings.
    """
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Non-finite Decimal value: {value}")
        if value == value.to_integral_value():
            return int(value)
        return float(value)

    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, UUID):
        return str(value)

    if isinstance(value, dict):
        return {
            str(key): _json_safe(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]

    return value


def _dispatch_to_backend(task_obj: Any, endpoint_path: str, payload: Dict[str, Any], allow_retry: bool = False) -> Dict[str, Any]:
    """Forwards a Celery task execution payload to the backend worker execution endpoint."""
    cfg = get_backend_callback_config()
    if not cfg["secret"]:
        raise RuntimeError("WORKER_INTERNAL_SECRET must be set before dispatching worker callbacks.")
    if cfg.get("require_tls") and not cfg["base_url"].startswith("https://"):
        raise RuntimeError(f"WORKER_REQUIRE_TLS is enabled; refusing plaintext backend URL ({cfg['base_url']}).")

    url = f"{cfg['base_url']}{endpoint_path}"
    headers = {
        "Content-Type": "application/json",
        "X-Worker-Secret": cfg["secret"],
    }

    current_retry = int(getattr(task_obj.request, "retries", 0) or 0)
    max_retries = int(getattr(task_obj, "max_retries", MAX_JOB_RETRIES) or MAX_JOB_RETRIES)
    body = {
        **payload,
        "task_id": str(getattr(task_obj.request, "id", "") or ""),
        "retries": current_retry,
        "max_retries": max_retries,
    }

    try:
        safe_body = _json_safe(body)

        resp = requests.post(
            url,
            json=safe_body,
            headers=headers,
            timeout=cfg["timeout"],
            allow_redirects=False,
        )
    except requests.RequestException as net_exc:
        if allow_retry and current_retry < max_retries:
            raise task_obj.retry(exc=net_exc, countdown=2**current_retry, max_retries=max_retries)
        raise RuntimeError(f"Backend worker endpoint unreachable ({url}): {net_exc}") from net_exc

    try:
        data = resp.json()
    except Exception:
        data = {"status": "failed", "error": resp.text}

    if 200 <= resp.status_code < 300:
        return data

    err_msg = str(data.get("error") or data.get("detail") or f"Backend HTTP {resp.status_code}")
    err = RuntimeError(err_msg)
    should_retry = allow_retry and (resp.status_code == 503 or data.get("status") == "retry") and current_retry < max_retries
    if should_retry:
        countdown = int(data.get("countdown") or (2**current_retry))
        raise task_obj.retry(exc=err, countdown=countdown, max_retries=max_retries)
    raise err


@celery_app.task(
    bind=True,
    name="scraper_app.tasks.extract_urls_task",
    max_retries=MAX_JOB_RETRIES,
    acks_late=True,
    reject_on_worker_lost=True,
)
def extract_urls_task(
    self,
    batch_id: str,
    city: str,
    locations_list: Optional[List[Dict[str, Any]]] = None,
    location_raw: Any = None,
    location_title: Optional[str] = None,
    max_pages: Optional[int] = None,
    explicit_user_id: Optional[Any] = None,
    push_to_queue: bool = False,
) -> Dict[str, Any]:
    return _dispatch_to_backend(
        self,
        "/api/internal/worker/extract-urls/",
        {
            "batch_id": batch_id,
            "city": city,
            "locations_list": locations_list,
            "location_raw": location_raw,
            "location_title": location_title,
            "max_pages": max_pages,
            "explicit_user_id": explicit_user_id,
            "push_to_queue": push_to_queue,
        },
        allow_retry=True,
    )


@celery_app.task(
    bind=True,
    name="scraper_app.tasks.process_restaurant_task",
    max_retries=MAX_JOB_RETRIES,
    acks_late=True,
    reject_on_worker_lost=True,
)
def process_restaurant_task(
    self,
    batch_id: str,
    job_record_id: Optional[int] = None,
    restaurant_url: str = "",
    name: str = "",
    city: str = "",
    location: str = "",
    max_review_pages: Optional[int] = 10,
    resume_stage: Optional[str] = None,
) -> Dict[str, Any]:
    return _dispatch_to_backend(
        self,
        "/api/internal/worker/process-restaurant/",
        {
            "batch_id": batch_id,
            "job_record_id": job_record_id,
            "restaurant_url": restaurant_url,
            "name": name,
            "city": city,
            "location": location,
            "max_review_pages": max_review_pages,
            "resume_stage": resume_stage,
        },
        allow_retry=True,
    )


@celery_app.task(
    bind=True,
    name="scraper_app.tasks.run_fair_feeder",
    ignore_result=True,
)
def run_fair_feeder(self, jobs_limit: Optional[int] = None) -> Dict[str, Any]:
    return _dispatch_to_backend(
        self,
        "/api/internal/worker/run-fair-feeder/",
        {"jobs_limit": jobs_limit},
        allow_retry=False,
    )


@celery_app.task(
    bind=True,
    name="scraper_app.tasks.recover_failed_restaurant_jobs",
)
def recover_failed_restaurant_jobs(self, jobs_limit: Optional[int] = None) -> Dict[str, Any]:
    return _dispatch_to_backend(
        self,
        "/api/internal/worker/recover-failed/",
        {"jobs_limit": jobs_limit},
        allow_retry=False,
    )
