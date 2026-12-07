"""
views/failed_jobs_views.py
Two-Phase Failed Jobs Recovery Engine:
1. Primary phase: When a job exhausts 3 retries, `push_to_failed_queue()` sets its status
   (`details_failed` / `reviews_failed`) and pushes it into the `'zomato_failed'` Redis queue.
2. Secondary phase (Beat every 5 minutes or manual requeue): `FailedJobsHandler.process_failed_jobs()`
   pops jobs from `'zomato_failed'` (plus recoverable DB rows), resets `retries_count=0` with
   `secondary_attempt_done=True`, and dispatches them back to `'zomato'` to be handled by status.
3. If the secondary 3-retry cycle also fails, `handle_final_failure_record()` marks the job
   `failed_all_retries`, saves a fallback `RestaurantRecord`, and settles the batch.
"""

import json
import logging
from typing import Any, Dict, List, Optional, Set

from django.conf import settings
from django.db import models, transaction
from django.utils import timezone
from rest_framework import generics, permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.drf.permissions import IsBatchOwnerOrStaff, is_staff_or_superuser
from scraper_app.models import RestaurantJob, ScrapeBatch
from scraper_app.serializers.batch_serializers import RestaurantJobSerializer
from scraper_app.serializers.pipeline_serializers import FailedJobRequeueSerializer
from scraper_app.views.base_task_views import BaseTask
from scraper_app.views.base_views import BatchLookupMixin
from scraper_app.views.fair_queue_views import (
    FairQueue,
    _decode_redis_text,
    get_celery_broker_connection,
)

logger = logging.getLogger("failed_jobs")

MAX_JOB_RETRIES = int(getattr(settings, "CELERY_TASK_MAX_RETRIES", 3))
RECOVERABLE_FAILED_STAGES = ["details_failed", "reviews_failed", "failed"]
FAILED_STAGES = ["details_failed", "reviews_failed", "failed_all_retries", "failed"]


class FailedJobsHandler:
    """Manages failed-queue routing (`zomato_failed`), 5-minute Beat requeues, and final fallbacks."""

    def __init__(self, queues: Optional[List[str]] = None) -> None:
        self.queues = queues or [FairQueue.get_root_queue_name()]
        self.failed_queue = FairQueue.get_failed_queue_name()

    def get_failed_counts(self) -> Dict[str, int]:
        recoverable_count = (
            RestaurantJob.objects.filter(stage__in=RECOVERABLE_FAILED_STAGES)
            .exclude(batch__status="terminated")
            .count()
        )
        counts = {q_name: recoverable_count for q_name in self.queues}
        try:
            counts[self.failed_queue] = int(get_celery_broker_connection().llen(self.failed_queue))
        except Exception:
            counts[self.failed_queue] = 0
        return counts

    def push_to_failed_queue(
        self,
        job_record: RestaurantJob,
        fail_stage: str,
        error: str = "",
    ) -> None:
        """Sets status (`details_failed` / `reviews_failed`) and pushes job to Redis `zomato_failed` queue."""
        clean_stage = "reviews_failed" if fail_stage == "reviews_failed" else "details_failed"
        job_record.stage = clean_stage
        job_record.retries_count = MAX_JOB_RETRIES
        job_record.error_message = error or job_record.error_message
        job_record.save(update_fields=["stage", "retries_count", "error_message", "updated_at"])

        broker_conn = get_celery_broker_connection()
        payload = {
            "job_record_id": job_record.id,
            "batch_id": str(job_record.batch_id),
            "resume_stage": clean_stage,
            "error": job_record.error_message,
        }
        try:
            # Avoid duplicate entries for the same job_record_id in zomato_failed
            for raw_item in broker_conn.lrange(self.failed_queue, 0, -1):
                existing = json.loads(_decode_redis_text(raw_item))
                if int(existing.get("job_record_id") or 0) == job_record.id:
                    broker_conn.lrem(self.failed_queue, 0, raw_item)
        except Exception:
            pass

        broker_conn.rpush(self.failed_queue, json.dumps(payload))
        logger.warning(
            "[FAILED_QUEUE] Pushed job %d (stage=%s) into '%s' after %d primary retries.",
            job_record.id,
            clean_stage,
            self.failed_queue,
            MAX_JOB_RETRIES,
        )

    def _pop_from_failed_queue(
        self,
        batch_id: Optional[str] = None,
        max_jobs: Optional[int] = None,
    ) -> List[int]:
        """Pops matching job_record_ids from Redis `zomato_failed` list (optionally capped by max_jobs)."""
        broker_conn = get_celery_broker_connection()
        job_ids: List[int] = []
        keep_items: List[str] = []
        target_batch = str(batch_id) if batch_id else ""

        while True:
            if max_jobs is not None and max_jobs > 0 and len(job_ids) >= max_jobs:
                break
            raw_item = broker_conn.lpop(self.failed_queue)
            if raw_item is None:
                break
            text = _decode_redis_text(raw_item)
            try:
                data = json.loads(text)
            except Exception:
                continue
            item_batch = str(data.get("batch_id") or "")
            jid = data.get("job_record_id")
            if target_batch and item_batch != target_batch:
                keep_items.append(text)
            elif jid:
                job_ids.append(int(jid))

        for item in keep_items:
            broker_conn.rpush(self.failed_queue, item)
        return job_ids

    def _sync_orphaned_celery_failures(self, batch_id: Optional[str] = None) -> None:
        """Marks in-flight DB jobs whose Celery task reached FAILURE state so recovery picks them up."""
        try:
            from celery.result import AsyncResult
            from zomato_scraper.celery import app as celery_app
        except Exception:
            return

        qs = (
            RestaurantJob.objects.filter(
                stage__in=["pending", "queued", "processing_details", "processing_reviews"],
                celery_task_id__gt="",
            )
            .exclude(batch__status="terminated")
            .order_by("id")
        )
        if batch_id:
            qs = qs.filter(batch_id=str(batch_id))

        for job_record in qs:
            try:
                res = AsyncResult(job_record.celery_task_id, app=celery_app)
                if res.state == "FAILURE":
                    new_stage = "reviews_failed" if job_record.stage == "processing_reviews" else "details_failed"
                    err_msg = str(res.result or job_record.error_message or "Celery task failed")
                    updated = RestaurantJob.objects.filter(
                        id=job_record.id,
                        stage=job_record.stage,
                        celery_task_id=job_record.celery_task_id,
                    ).update(
                        stage=new_stage,
                        retries_count=MAX_JOB_RETRIES,
                        error_message=err_msg,
                        updated_at=timezone.now(),
                    )
                    if updated == 0:
                        continue
            except Exception:
                continue

    def process_failed_jobs(
        self,
        batch_id: Optional[str] = None,
        max_jobs: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Consumes `'zomato_failed'` + recoverable failed DB jobs (up to `max_jobs` or queue cap):
        - If `not secondary_attempt_done`: atomically claims the failed row, resets `retries_count=0`,
          sets `secondary_attempt_done=True`, and dispatches into `'zomato'` with `resume_stage`.
        - If `secondary_attempt_done`: marks permanently failed (`failed_all_retries`) and saves fallback.
        """
        from scraper_app.tasks import process_restaurant_task
        from scraper_app.views.fair_queue_views import (
            FAIR_FEEDER_LOCK_KEY,
            get_configured_max_queue_jobs,
            get_redis_connection,
        )

        conn = get_redis_connection()
        lock = conn.lock("zomato:failed_recovery:lock", timeout=15, blocking_timeout=2)
        acquired = False
        feeder_lock = None
        feeder_locked = False
        try:
            try:
                acquired = bool(lock.acquire(blocking=True))
            except Exception:
                acquired = False
            if not acquired:
                return {
                    "requeued_count": 0,
                    "requeued_job_ids": [],
                    "fallback_saved_count": 0,
                    "fallback_saved_job_ids": [],
                    "status": "busy",
                }

            feeder_lock = conn.lock(FAIR_FEEDER_LOCK_KEY, timeout=15, blocking_timeout=5)
            try:
                feeder_locked = bool(feeder_lock.acquire(blocking=True))
            except Exception:
                feeder_locked = False
            if not feeder_locked:
                return {
                    "requeued_count": 0,
                    "requeued_job_ids": [],
                    "fallback_saved_count": 0,
                    "fallback_saved_job_ids": [],
                    "status": "busy",
                }

            self._sync_orphaned_celery_failures(batch_id=batch_id)
            popped_ids = self._pop_from_failed_queue(batch_id=batch_id, max_jobs=max_jobs)

            # Exclude mid-cycle Celery backoff retries (0 < retries_count < MAX_JOB_RETRIES);
            # allow retries_count == 0 (manual/seeded failures), retries_count >= MAX_JOB_RETRIES, or terminal 'failed'.
            retry_eligible_q = (
                models.Q(retries_count=0)
                | models.Q(retries_count__gte=MAX_JOB_RETRIES)
                | models.Q(stage="failed")
            )
            qs = (
                RestaurantJob.objects.select_related("batch")
                .filter(retry_eligible_q, stage__in=RECOVERABLE_FAILED_STAGES)
                .exclude(batch__status="terminated")
                .order_by("id")
            )
            if batch_id:
                qs = qs.filter(batch_id=str(batch_id))

            jobs_by_id: Dict[int, RestaurantJob] = {j.id: j for j in qs}
            if popped_ids:
                for j in (
                    RestaurantJob.objects.select_related("batch")
                    .filter(retry_eligible_q, id__in=popped_ids, stage__in=RECOVERABLE_FAILED_STAGES)
                    .exclude(batch__status="terminated")
                ):
                    jobs_by_id.setdefault(j.id, j)

            requeued_jobs: List[str] = []
            fallback_saved_jobs: List[str] = []
            seen_ids: Set[int] = set()
            queue_name = self.queues[0] if self.queues else FairQueue.get_root_queue_name()

            broker_conn = get_celery_broker_connection()
            global_cap = get_configured_max_queue_jobs(connection=conn)
            try:
                current_queued = int(broker_conn.llen(queue_name))
                remaining_cap = max(0, global_cap - current_queued)
            except Exception as llen_err:
                logger.warning(
                    "[RECOVERY] Broker LLEN check failed for '%s'; skipping queue publications this run: %s",
                    queue_name,
                    llen_err,
                )
                remaining_cap = 0
            effective_requeue_cap = (
                min(int(max_jobs), remaining_cap) if (max_jobs is not None and max_jobs > 0) else remaining_cap
            )

            try:
                from celery.result import AsyncResult
                from zomato_scraper.celery import app as celery_app
            except Exception:
                AsyncResult = None
                celery_app = None

            for job_id in sorted(jobs_by_id.keys()):
                if max_jobs is not None and max_jobs > 0 and (len(requeued_jobs) + len(fallback_saved_jobs)) >= max_jobs:
                    break
                if job_id in seen_ids:
                    continue
                seen_ids.add(job_id)
                job_record = jobs_by_id[job_id]
                batch = job_record.batch
                if not batch or batch.status == "terminated":
                    continue

                if job_record.celery_task_id and AsyncResult is not None and celery_app is not None:
                    try:
                        if AsyncResult(job_record.celery_task_id, app=celery_app).state == "RETRY":
                            continue
                    except Exception:
                        pass

                if job_record.secondary_attempt_done:
                    if self.handle_final_failure_record(
                        job_record,
                        error=job_record.error_message or f"Exhausted primary and secondary {MAX_JOB_RETRIES}-retry cycles",
                    ):
                        fallback_saved_jobs.append(str(job_record.id))
                    continue

                if len(requeued_jobs) >= effective_requeue_cap:
                    continue

                orig_stage = job_record.stage
                orig_retries = job_record.retries_count
                resume_stage = "reviews_failed" if orig_stage == "reviews_failed" else "details_failed"
                claimed = RestaurantJob.objects.filter(
                    retry_eligible_q,
                    id=job_record.id,
                    stage=orig_stage,
                    celery_task_id=job_record.celery_task_id,
                    secondary_attempt_done=False,
                ).update(
                    secondary_attempt_done=True,
                    retries_count=0,
                    stage="pending",
                    updated_at=timezone.now(),
                )
                if claimed != 1:
                    continue

                try:
                    async_res = process_restaurant_task.apply_async(
                        kwargs={
                            "batch_id": str(batch.requestid),
                            "job_record_id": job_record.id,
                            "restaurant_url": job_record.page_url,
                            "name": job_record.name,
                            "city": batch.city,
                            "location": batch.location,
                            "max_review_pages": 10,
                            "resume_stage": resume_stage,
                        },
                        queue=queue_name,
                    )
                except Exception:
                    RestaurantJob.objects.filter(id=job_record.id, stage="pending").update(
                        secondary_attempt_done=False,
                        retries_count=orig_retries,
                        stage=orig_stage,
                        updated_at=timezone.now(),
                    )
                    raise

                RestaurantJob.objects.filter(id=job_record.id, stage="pending").update(
                    stage="queued",
                    celery_task_id=str(async_res.id),
                    updated_at=timezone.now(),
                )
                RestaurantJob.objects.filter(id=job_record.id).exclude(stage="pending").update(
                    celery_task_id=str(async_res.id),
                    updated_at=timezone.now(),
                )
                requeued_jobs.append(str(async_res.id))
                logger.info(
                    "[RECOVERY] Dispatched failed job %d (task=%s, resume_stage=%s) from '%s' to '%s'",
                    job_record.id,
                    async_res.id,
                    resume_stage,
                    self.failed_queue,
                    queue_name,
                )

            return {
                "requeued_count": len(requeued_jobs),
                "requeued_job_ids": requeued_jobs,
                "fallback_saved_count": len(fallback_saved_jobs),
                "fallback_saved_job_ids": fallback_saved_jobs,
            }
        finally:
            if feeder_locked and feeder_lock is not None:
                try:
                    feeder_lock.release()
                except Exception:
                    pass
            if acquired:
                try:
                    lock.release()
                except Exception:
                    pass

    def process_failed_jobs_for_batch(self, batch_id: str) -> Dict[str, Any]:
        """Requeues recoverable failed jobs for a specific batch or finalizes it if settled."""
        batch = ScrapeBatch.objects.filter(requestid=batch_id).first()
        if not batch:
            return {"status": "error", "message": f"Batch {batch_id} not found", "requeued_count": 0}
        if batch.status == "terminated":
            return {"status": "terminated", "requeued_count": 0}

        pending_count = RestaurantJob.objects.filter(
            batch=batch,
            stage__in=["pending", "queued", "in_progress", "processing_details", "processing_reviews", "details_done"],
        ).count()
        if pending_count > 0:
            return {"status": "in_progress", "pending_jobs": pending_count, "requeued_count": 0}

        recovery_res = self.process_failed_jobs(batch_id=str(batch.requestid))
        if recovery_res.get("status") == "busy":
            return {"status": "busy", "requeued_count": 0, "fallback_saved_count": 0}
        if recovery_res["requeued_count"] == 0:
            batch.refresh_from_db()
            done = (
                RestaurantJob.objects.filter(batch=batch, stage="completed").count()
                + RestaurantJob.objects.filter(batch=batch, stage="failed_all_retries").count()
            )
            remaining_failed = RestaurantJob.objects.filter(
                batch=batch,
                stage__in=RECOVERABLE_FAILED_STAGES,
            ).count()
            if (
                not str(batch.extraction_task_id or "").strip()
                and batch.total_restaurants > 0
                and done >= batch.total_restaurants
                and batch.status != "completed"
            ):
                BaseTask.sync_batch_progress(batch)
                from scraper_app.views.producer_views import complete_or_terminate_batch_and_advance

                complete_or_terminate_batch_and_advance(batch, status="completed", delay_seconds=1.0)
                try:
                    from scraper_app.alerts import check_and_alert_batch_status

                    batch.refresh_from_db()
                    check_and_alert_batch_status(batch)
                except Exception:
                    pass
                batch.refresh_from_db()
            if remaining_failed == 0 and batch.status == "completed":
                return {
                    "status": "completed",
                    "requeued_count": 0,
                    "fallback_saved_count": recovery_res["fallback_saved_count"],
                }
            return {
                "status": "pending_recovery",
                "batch_status": batch.status,
                "requeued_count": 0,
                "remaining_failed_jobs": remaining_failed,
                "fallback_saved_count": recovery_res["fallback_saved_count"],
            }

        return {
            "status": "requeued",
            "requeued_count": recovery_res["requeued_count"],
            "requeued_job_ids": recovery_res["requeued_job_ids"],
            "fallback_saved_count": recovery_res["fallback_saved_count"],
        }

    def save_fallback_record(self, batch: ScrapeBatch, job_record: RestaurantJob, error: str = "") -> None:
        res_id = job_record.restaurant_id or (abs(hash(job_record.page_url or job_record.name)) % (10**9))
        clean_path = BaseTask.normalize_url_path(job_record.page_url) or f"/fallback/{job_record.id}"
        try:
            BaseTask.upsert_restaurant_record(
                batch=batch,
                clean_path=clean_path,
                record_defaults={
                    "restaurant_id": res_id,
                    "name": job_record.name or "Restaurant",
                    "city": batch.city,
                    "location": batch.location,
                    "reviews": [],
                    "total_reviews": 0,
                    "status": "failed_all_retries",
                    "raw_data": {"error": error, "status": "failed_all_retries"},
                    "delivery_document": {"error": error, "status": "failed_all_retries"},
                    "scraped_at": timezone.now(),
                },
            )
        except Exception as db_err:
            logger.error("[FAILED_JOBS] Error persisting fallback record: %s", db_err)
            raise

    def handle_final_failure_record(self, job_record: RestaurantJob, error: str = "") -> bool:
        """Marks a job permanently failed (`failed_all_retries`), saves fallback record, and settles batch."""
        now_ts = timezone.now()
        with transaction.atomic():
            locked_job = (
                RestaurantJob.objects.select_for_update()
                .select_related("batch")
                .filter(pk=job_record.pk)
                .first()
            )
            if not locked_job:
                return False
            if locked_job.stage in ("completed", "failed_all_retries", "terminated"):
                return False
            if locked_job.stage != job_record.stage:
                return False
            if (
                job_record.celery_task_id
                and locked_job.celery_task_id
                and locked_job.celery_task_id != job_record.celery_task_id
            ):
                return False

            batch = locked_job.batch
            if batch and batch.status == "terminated":
                return False

            locked_job.stage = "failed_all_retries"
            locked_job.retries_count = max(int(locked_job.retries_count or 0), MAX_JOB_RETRIES)
            locked_job.secondary_attempt_done = True
            locked_job.completed_at = locked_job.completed_at or now_ts
            locked_job.error_message = error or locked_job.error_message or f"Failed after {MAX_JOB_RETRIES} retries"
            locked_job.save(
                update_fields=["stage", "retries_count", "secondary_attempt_done", "completed_at", "error_message", "updated_at"]
            )
            if batch:
                self.save_fallback_record(batch=batch, job_record=locked_job, error=locked_job.error_message)

        if batch:
            try:
                batch = BaseTask.sync_batch_progress(batch)
                done = batch.completed_jobs + batch.failed_jobs
                if (
                    not str(batch.extraction_task_id or "").strip()
                    and batch.total_restaurants > 0
                    and done >= batch.total_restaurants
                    and batch.status != "completed"
                ):
                    from scraper_app.views.producer_views import complete_or_terminate_batch_and_advance

                    complete_or_terminate_batch_and_advance(batch, status="completed", delay_seconds=1.0)
                    try:
                        from scraper_app.alerts import check_and_alert_batch_status

                        batch.refresh_from_db()
                        check_and_alert_batch_status(batch)
                    except Exception:
                        pass
            except Exception as sync_err:
                logger.warning("[FAILED_JOBS] Error syncing batch progress after final failure: %s", sync_err)
        return True


def handle_failed_jobs(queue_name: Optional[str] = None, batch_id: Optional[str] = None) -> Dict[str, Any]:
    target_queue = queue_name or FairQueue.get_root_queue_name()
    return FailedJobsHandler(queues=[target_queue]).process_failed_jobs(batch_id=batch_id)


class FailedJobsStatusAPIView(generics.ListAPIView):
    """Lists failed RestaurantJob rows and `zomato_failed` queue counts."""

    serializer_class = RestaurantJobSerializer
    permission_classes = [permissions.IsAuthenticated]

    def get_queryset(self):
        user = self.request.user
        qs = RestaurantJob.objects.select_related("batch").filter(stage__in=FAILED_STAGES)
        if not is_staff_or_superuser(user):
            qs = qs.filter(batch__user=user)
        request_id = self.kwargs.get("request_id") or self.request.query_params.get("request_id")
        if request_id:
            qs = qs.filter(batch__requestid=str(request_id).strip())
        return qs.order_by("-updated_at")

    def list(self, request, *args, **kwargs) -> Response:
        queryset = self.get_queryset()
        serializer = self.get_serializer(queryset, many=True)
        handler = FailedJobsHandler()
        return Response(
            {
                "status": "success",
                "total": len(serializer.data),
                "max_retries": MAX_JOB_RETRIES,
                "registry_failed_counts": handler.get_failed_counts(),
                "failed_jobs": serializer.data,
            }
        )


class FailedJobsRequeueAPIView(BatchLookupMixin, APIView):
    """Triggers failed-job recovery into `'zomato'` by stage (`details_failed` / `reviews_failed`)."""

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def post(self, request, request_id: str = None) -> Response:
        payload = dict(request.data or {})
        if request_id and not payload.get("request_id"):
            payload["request_id"] = request_id

        serializer = FailedJobRequeueSerializer(data=payload)
        serializer.is_valid(raise_exception=True)
        resolved_batch_id = serializer.validated_data["resolved_batch_id"]

        root_queue = FairQueue.get_root_queue_name()
        handler = FailedJobsHandler(queues=[root_queue])
        if resolved_batch_id:
            batch = self.get_authorized_batch(request, resolved_batch_id)
            batch_res = handler.process_failed_jobs_for_batch(batch_id=str(batch.requestid))
            return Response(
                {
                    "status": "success",
                    "batch_id": str(batch.requestid),
                    "queue": root_queue,
                    "batch_recovery": batch_res,
                    "requeued_count": batch_res.get("requeued_count", 0),
                }
            )

        if not is_staff_or_superuser(request.user):
            return Response(
                {"status": "error", "message": "Staff authorization required for global failed-job recovery."},
                status=status.HTTP_403_FORBIDDEN,
            )

        reg_res = handler.process_failed_jobs()
        return Response({"status": "success", "queues": [root_queue], **reg_res})


failed_jobs_status_api = FailedJobsStatusAPIView.as_view()
failed_jobs_requeue_api = FailedJobsRequeueAPIView.as_view()
