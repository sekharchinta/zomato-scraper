"""
views/worker_manager_views.py
Focused Worker Manager: inspects live Celery workers & queues and assigns pending tasks
to workers via Bounded Fair-Feeder.
"""

from typing import Any, Dict, List, Tuple

from django.conf import settings
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.drf.permissions import is_staff_or_superuser
from scraper_app.models import RestaurantJob
from scraper_app.serializers.pipeline_serializers import WorkerAssignSerializer
from scraper_app.views.fair_queue_views import (
    FairQueue,
    feed_zomato_queue,
    get_celery_broker_connection,
)


def inspect_celery_workers() -> Tuple[List[Dict[str, Any]], int, int]:
    """Returns `(workers_list, active_tasks_count, reserved_tasks_count)` from live Celery workers."""
    from zomato_scraper.celery import app as celery_app

    workers_list: List[Dict[str, Any]] = []
    active_total = 0
    reserved_total = 0
    try:
        insp = celery_app.control.inspect(timeout=0.5)
        pings = insp.ping() or {}
        active_map = insp.active() or {}
        reserved_map = insp.reserved() or {}
        active_queues_map = insp.active_queues() or {}

        for worker_name in pings.keys():
            w_active = active_map.get(worker_name) or []
            w_reserved = reserved_map.get(worker_name) or []
            w_queues = [q.get("name") for q in (active_queues_map.get(worker_name) or []) if isinstance(q, dict)]
            active_total += len(w_active)
            reserved_total += len(w_reserved)
            workers_list.append(
                {
                    "name": worker_name,
                    "state": "busy" if w_active else "idle",
                    "active_tasks": len(w_active),
                    "reserved_tasks": len(w_reserved),
                    "queues": w_queues,
                }
            )
    except Exception:
        pass
    return workers_list, active_total, reserved_total


class WorkerManager:
    """Handles assigning pending tasks to Celery workers and reading worker/queue status."""

    @staticmethod
    def assign_tasks(mode: str = "notify") -> Dict[str, Any]:
        root_queue = FairQueue.get_root_queue_name()
        broker_conn = get_celery_broker_connection()
        feed_summary = feed_zomato_queue(broker_connection=broker_conn)

        if mode == "notify":
            try:
                from scraper_app.tasks import run_fair_feeder

                run_fair_feeder.apply_async()
            except Exception:
                pass

        return {
            "queue": root_queue,
            "fed_jobs": feed_summary.get("fed_jobs", 0),
            "queued_jobs": int(broker_conn.llen(root_queue)),
        }

    @staticmethod
    def get_status(user: Any) -> Dict[str, Any]:
        staff = is_staff_or_superuser(user)
        root_queue = FairQueue.get_root_queue_name()
        extraction_queue = FairQueue.get_extraction_queue_name()
        scheduler_queue = FairQueue.get_scheduler_queue_name()
        failed_queue = FairQueue.get_failed_queue_name()
        broker_conn = get_celery_broker_connection()
        active_workers, active_tasks_count, reserved_tasks_count = inspect_celery_workers()

        job_qs = RestaurantJob.objects.all() if staff else RestaurantJob.objects.filter(batch__user=user)
        stage_counts = {
            "pending": job_qs.filter(stage="pending").count(),
            "queued": job_qs.filter(stage="queued").count(),
            "processing_details": job_qs.filter(stage="processing_details").count(),
            "details_done": job_qs.filter(stage="details_done").count(),
            "processing_reviews": job_qs.filter(stage="processing_reviews").count(),
            "completed": job_qs.filter(stage="completed").count(),
            "details_failed": job_qs.filter(stage="details_failed").count(),
            "reviews_failed": job_qs.filter(stage="reviews_failed").count(),
            "failed_all_retries": job_qs.filter(stage="failed_all_retries").count(),
        }

        queues_summary = []
        for q_name in (root_queue, extraction_queue, scheduler_queue, failed_queue):
            try:
                q_len = int(broker_conn.llen(q_name))
            except Exception:
                q_len = 0
            queues_summary.append(
                {
                    "queue": q_name,
                    "queued_jobs": q_len,
                    "started_jobs": active_tasks_count if q_name == root_queue else 0,
                    "reserved_jobs": reserved_tasks_count if q_name == root_queue else 0,
                    "failed_jobs": (
                        stage_counts["details_failed"]
                        + stage_counts["reviews_failed"]
                        + stage_counts["failed_all_retries"]
                    )
                    if q_name in (root_queue, failed_queue)
                    else 0,
                }
            )

        return {
            "status": "success",
            "worker_engine": "celery",
            "broker": "redis",
            "workers_online": len(active_workers),
            "queue": root_queue,
            "queues": queues_summary,
            "workers": active_workers,
            "beat_schedule": list((getattr(settings, "CELERY_BEAT_SCHEDULE", {}) or {}).keys()),
            "job_stages": stage_counts,
        }


class WorkerManagerStatusAPIView(APIView):
    """Returns live Celery worker status, broker queue lengths, Beat schedule, and job stage counts."""

    permission_classes = [permissions.IsAuthenticated]

    def get(self, request) -> Response:
        return Response(WorkerManager.get_status(request.user))


class WorkerManagerAssignAPIView(APIView):
    """Assigns pending DB tasks into the Celery `'zomato'` queue via Bounded Fair-Feeder."""

    permission_classes = [permissions.IsAuthenticated]

    def post(self, request) -> Response:
        serializer = WorkerAssignSerializer(data=request.data or {})
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data

        user = request.user
        staff = is_staff_or_superuser(user)
        requested_queue = str(data.get("queue_name") or "").strip()
        if not staff and requested_queue.startswith("user_") and requested_queue != f"user_{user.id}":
            return Response(
                {
                    "status": "error",
                    "code": "permission_denied",
                    "message": "Permission denied: You can only assign workers to your own queue.",
                },
                status=status.HTTP_403_FORBIDDEN,
            )

        mode = data["mode"]
        assign_res = WorkerManager.assign_tasks(mode=mode)
        return Response(
            {
                "status": "success",
                "worker_engine": "celery",
                "mode": mode,
                "workers_requested": data["workers_per_user"],
                **assign_res,
            }
        )


worker_manager_status_api = WorkerManagerStatusAPIView.as_view()
worker_manager_assign_api = WorkerManagerAssignAPIView.as_view()
