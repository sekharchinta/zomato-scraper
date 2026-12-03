"""
worker_app/celery_app.py
Standalone Celery application instance for workers (zero Django dependency).
"""

from celery import Celery

from worker_app.config import (
    CELERY_EXTRACTION_QUEUE,
    CELERY_SCHEDULER_QUEUE,
    SINGLE_QUEUE_NAME,
    TIME_ZONE,
    get_celery_urls,
)

urls = get_celery_urls()

celery_app = Celery(
    "zomato_scraper",
    broker=urls["broker_url"],
    backend=urls["result_backend"],
    include=["worker_app.tasks"],
    fixups=[],
)

celery_app.conf.update(
    task_default_queue=SINGLE_QUEUE_NAME,
    task_routes={
        "scraper_app.tasks.extract_urls_task": {"queue": CELERY_EXTRACTION_QUEUE},
        "scraper_app.tasks.process_restaurant_task": {"queue": SINGLE_QUEUE_NAME},
        "scraper_app.tasks.run_fair_feeder": {"queue": CELERY_SCHEDULER_QUEUE},
        "scraper_app.tasks.recover_failed_restaurant_jobs": {"queue": CELERY_SCHEDULER_QUEUE},
    },
    task_track_started=True,
    task_send_sent_event=True,
    worker_send_task_events=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    result_expires=3600,
    broker_connection_retry_on_startup=True,
    broker_transport_options={"visibility_timeout": 7200},
    timezone=TIME_ZONE,
    enable_utc=False,
)
