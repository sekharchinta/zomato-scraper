"""
worker_app/run.py
Pure Celery worker launcher (zero business logic, zero DB/Django dependencies):
    python -m worker_app.run --role extraction --workers 2
    python -m worker_app.run --role restaurant --workers 6
    python -m worker_app.run --role scheduler --workers 2
    python -m worker_app.run --role all --workers 6
"""

import argparse
import os
import sys
import uuid

from worker_app.celery_app import celery_app
from worker_app.config import CELERY_EXTRACTION_QUEUE, CELERY_SCHEDULER_QUEUE, SINGLE_QUEUE_NAME

ROLE_QUEUES = {
    "extraction": [CELERY_EXTRACTION_QUEUE],
    "restaurant": [SINGLE_QUEUE_NAME],
    "scheduler": [CELERY_SCHEDULER_QUEUE],
    "all": [SINGLE_QUEUE_NAME, CELERY_EXTRACTION_QUEUE, CELERY_SCHEDULER_QUEUE],
}


def build_worker_argv(
    role: str = "all",
    workers: int = 6,
    queue: str = "",
    hostname: str = "",
    beat: bool = False,
    loglevel: str = "INFO",
):
    clean_role = role if role in ROLE_QUEUES else "all"
    concurrency = max(1, min(int(workers), 24))
    target_queues = queue.strip() or ",".join(ROLE_QUEUES[clean_role])
    node_name = hostname.strip() or f"worker-{clean_role}-{os.getpid()}-{uuid.uuid4().hex[:4]}@%h"

    argv = [
        "worker",
        f"--queues={target_queues}",
        f"--concurrency={concurrency}",
        f"--hostname={node_name}",
        f"--loglevel={loglevel}",
        "-E",
    ]
    if beat:
        argv.append("--beat")
    return argv, target_queues, node_name, concurrency


def main(cli_args=None) -> None:
    parser = argparse.ArgumentParser(description="Pure Celery Worker Launcher")
    parser.add_argument("--role", "-r", choices=sorted(ROLE_QUEUES.keys()), default="all")
    parser.add_argument("--workers", "-w", type=int, default=6)
    parser.add_argument("--queue", "-q", type=str, default="")
    parser.add_argument("--hostname", "-n", type=str, default="")
    parser.add_argument("--beat", "-B", action="store_true")
    parser.add_argument("--loglevel", "-l", type=str, default="INFO")
    args = parser.parse_args(cli_args)

    argv, target_queues, node_name, concurrency = build_worker_argv(
        role=args.role,
        workers=args.workers,
        queue=args.queue,
        hostname=args.hostname,
        beat=args.beat,
        loglevel=args.loglevel,
    )

    print(f"Starting pure Celery worker '{node_name}' on [{target_queues}] (concurrency={concurrency})")
    celery_app.worker_main(argv=argv)


if __name__ == "__main__":
    main(sys.argv[1:])
