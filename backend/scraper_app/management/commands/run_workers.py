"""
Management command to start a Celery worker (and optional embedded Beat) for Zomato Scraper.
Can be launched concurrently across as many terminals as desired (no worker lock; unique node name per process).
"""

import os
import uuid
from typing import Any

from django.core.management.base import BaseCommand

from scraper_app.views.fair_queue_views import FairQueue, feed_zomato_queue


ROLE_QUEUES = {
    "extraction": lambda: [FairQueue.get_extraction_queue_name()],
    "restaurant": lambda: [FairQueue.get_root_queue_name()],
    "scheduler": lambda: [FairQueue.get_scheduler_queue_name()],
    "all": lambda: [
        FairQueue.get_root_queue_name(),
        FairQueue.get_extraction_queue_name(),
        FairQueue.get_scheduler_queue_name(),
    ],
}


class Command(BaseCommand):
    help = "Run Celery worker for a specific role ('extraction', 'restaurant', 'scheduler', or 'all')"

    def add_arguments(self, parser: Any) -> None:
        parser.add_argument("--workers", "-w", type=int, default=6, help="Celery worker concurrency (default: 6)")
        parser.add_argument(
            "--role",
            "-r",
            type=str,
            choices=sorted(ROLE_QUEUES.keys()),
            default="all",
            help="Dedicated worker role: 'extraction' (zomato_extraction), 'restaurant' (zomato), 'scheduler' (zomato_scheduler), or 'all'",
        )
        parser.add_argument("--queue", "-q", type=str, default=None, help="Explicit comma-separated Celery queues (overrides --role)")
        parser.add_argument(
            "--hostname",
            "-n",
            type=str,
            default=None,
            help="Unique Celery node name (defaults to auto-generated worker-<role>-<pid>-<id>@%%h)",
        )
        parser.add_argument("--beat", "-B", action="store_true", help="Embed Celery Beat scheduler")
        parser.add_argument("--loglevel", "-l", type=str, default="INFO", help="Celery log level (default: INFO)")

    def handle(self, *args: Any, **options: Any) -> None:
        from zomato_scraper.celery import app as celery_app

        role = str(options.get("role") or "all").strip().lower()
        if role not in ROLE_QUEUES:
            role = "all"

        concurrency = max(1, min(int(options["workers"]), 24))
        queue_list = ROLE_QUEUES[role]()
        target_queues = options["queue"] or ",".join(queue_list)
        hostname = options["hostname"] or f"worker-{role}-{os.getpid()}-{uuid.uuid4().hex[:4]}@%h"

        if any(q.strip() in (FairQueue.get_root_queue_name(), FairQueue.get_scheduler_queue_name()) for q in target_queues.split(",")):
            try:
                feed_zomato_queue()
            except Exception:
                pass

        argv = [
            "worker",
            f"--queues={target_queues}",
            f"--concurrency={concurrency}",
            f"--hostname={hostname}",
            f"--loglevel={options['loglevel']}",
            "-E",
        ]
        if options["beat"]:
            argv.append("--beat")

        self.stdout.write(
            self.style.SUCCESS(
                f"Starting Celery worker '{hostname}' on [{target_queues}] (concurrency={concurrency})"
            )
        )
        celery_app.worker_main(argv=argv)
