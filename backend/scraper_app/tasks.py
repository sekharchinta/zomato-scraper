"""
Individual Celery tasks and shared backend execution entrypoints for Zomato Scraper.

Note: Standalone `worker/` handles Redis queue routing & worker concurrency only,
forwarding task executions to these exact backend functions over internal HTTP (`/api/internal/worker/...`)
or via Celery tasks directly during eager test runs.
"""

import logging
from typing import Any, Callable, Dict, List, Optional

from celery import shared_task
from django.db import models
from django.utils import timezone

from scraper_app.models import RestaurantJob, ScrapeBatch
from scraper_app.views.base_task_views import (
    MAX_JOB_RETRIES,
    BaseTask,
    RestaurantPipelineOrchestrator,
    check_batch_active,
    get_active_scraper,
)

logger = logging.getLogger("celery_tasks")


def run_extract_urls_logic(
    batch_id: str,
    city: str,
    locations_list: Optional[List[Dict[str, Any]]] = None,
    location_raw: Any = None,
    location_title: Optional[str] = None,
    max_pages: Optional[int] = None,
    explicit_user_id: Optional[Any] = None,
    push_to_queue: bool = False,
    task_id: str = "",
    current_retry: int = 0,
    max_retries: int = MAX_JOB_RETRIES,
    retry_callback: Optional[Callable[[Exception, int], Any]] = None,
) -> Dict[str, Any]:
    """Core backend implementation for `extract_urls_task`."""
    if not check_batch_active(batch_id, "extract_urls_task"):
        return {"status": "terminated", "batch_id": batch_id}

    from scraper_app.views.url_extraction_views import _execute_user_url_extraction

    try:
        if task_id:
            ScrapeBatch.objects.filter(requestid=batch_id).update(
                extraction_task_id=task_id,
                updated_at=timezone.now(),
            )
        return _execute_user_url_extraction(
            batch_id=batch_id,
            city=city,
            locations_list=locations_list,
            location_raw=location_raw,
            location_title=location_title,
            max_pages=max_pages,
            explicit_user_id=explicit_user_id,
            push_to_queue=push_to_queue,
            mark_failed_on_error=False,
        )
    except Exception as exc:
        if not check_batch_active(batch_id, "extract_urls_task retry check"):
            return {"status": "terminated", "batch_id": batch_id}

        if current_retry < max_retries:
            countdown = 2**current_retry
            if retry_callback is not None:
                retry_callback(exc, countdown)
            return {"status": "retry", "countdown": countdown, "error": str(exc), "batch_id": batch_id}

        batch = ScrapeBatch.objects.filter(requestid=batch_id).first()
        if batch:
            from scraper_app.views.producer_views import complete_or_terminate_batch_and_advance

            complete_or_terminate_batch_and_advance(
                batch,
                status="failed",
                error_message=f"URL extraction failed after {max_retries} retries: {exc}",
            )
        raise


def run_process_restaurant_logic(
    batch_id: str,
    job_record_id: Optional[int] = None,
    restaurant_url: str = "",
    name: str = "",
    city: str = "",
    location: str = "",
    max_review_pages: Optional[int] = 10,
    resume_stage: Optional[str] = None,
    task_id: str = "",
    current_retry: int = 0,
    max_retries: int = MAX_JOB_RETRIES,
    retry_callback: Optional[Callable[[Exception, int], Any]] = None,
) -> Dict[str, Any]:
    """Core backend implementation for `process_restaurant_task`."""
    from scraper_app.views.failed_jobs_views import FailedJobsHandler

    if not check_batch_active(batch_id, f"process_restaurant_task:{restaurant_url}"):
        if job_record_id:
            RestaurantJob.objects.filter(id=job_record_id, batch_id=batch_id).exclude(stage="completed").update(
                stage="terminated",
                updated_at=timezone.now(),
            )
        return {"status": "terminated", "batch_id": batch_id, "job_id": job_record_id}

    job_record = (
        RestaurantJob.objects.select_related("batch").filter(id=job_record_id, batch_id=batch_id).first()
        if job_record_id
        else None
    )
    effective_resume_stage = resume_stage

    if job_record:
        if (
            task_id
            and job_record.celery_task_id
            and job_record.celery_task_id not in (task_id, f"claiming:{task_id}")
            and job_record.stage not in ("pending", "queued")
        ):
            return {"status": "superseded", "batch_id": batch_id, "job_id": job_record.id}

        if task_id and job_record.celery_task_id != task_id:
            updated_owner = (
                RestaurantJob.objects.filter(id=job_record.id, batch_id=batch_id)
                .filter(
                    models.Q(celery_task_id=task_id)
                    | models.Q(celery_task_id=f"claiming:{task_id}")
                    | models.Q(celery_task_id="")
                    | models.Q(stage__in=("pending", "queued"))
                )
                .exclude(stage__in=("completed", "failed_all_retries", "terminated"))
                .update(celery_task_id=task_id, updated_at=timezone.now())
            )
            job_record.refresh_from_db()
            if updated_owner == 0 and job_record.celery_task_id != task_id:
                if job_record.stage == "completed":
                    return {"status": "success", "stage": "completed", "job_id": job_record.id, "deduplicated": True}
                if job_record.stage == "failed_all_retries":
                    return {"status": "failed", "stage": "failed_all_retries", "job_id": job_record.id}
                return {
                    "status": "terminated" if job_record.stage == "terminated" else "superseded",
                    "batch_id": batch_id,
                    "job_id": job_record.id,
                }

        if job_record.stage == "completed":
            return {"status": "success", "stage": "completed", "job_id": job_record.id, "deduplicated": True}

        if job_record.stage == "failed_all_retries":
            return {"status": "failed", "stage": "failed_all_retries", "job_id": job_record.id}

        if job_record.stage in ("details_done", "processing_reviews", "reviews_failed") and effective_resume_stage in (
            None,
            "pending",
            "queued",
            "details_failed",
        ):
            effective_resume_stage = job_record.stage
        elif effective_resume_stage is None and job_record.stage == "details_failed":
            effective_resume_stage = job_record.stage

    orchestrator = RestaurantPipelineOrchestrator(scraper_factory=get_active_scraper)

    try:
        result = orchestrator.execute(
            batch_id=batch_id,
            job_record_id=job_record_id,
            restaurant_url=restaurant_url,
            name=name,
            city=city,
            location=location,
            max_review_pages=max_review_pages,
            resume_stage=effective_resume_stage,
            celery_task_id=task_id or None,
        )
        if result.get("status") == "failed":
            job_record = (
                RestaurantJob.objects.select_related("batch").filter(id=job_record_id, batch_id=batch_id).first()
                if job_record_id
                else job_record
            )
            err_msg = (job_record.error_message if job_record else "") or "Restaurant details extraction failed"
            raise RuntimeError(err_msg)
        return result
    except Exception as exc:
        if not check_batch_active(batch_id, f"process_restaurant_task retry check:{restaurant_url}"):
            return {"status": "terminated", "batch_id": batch_id, "job_id": job_record_id}

        if job_record_id:
            job_record = RestaurantJob.objects.select_related("batch").filter(id=job_record_id, batch_id=batch_id).first()

        fail_stage = (
            "reviews_failed"
            if (job_record and job_record.stage in ("details_done", "processing_reviews", "reviews_failed"))
            else "details_failed"
        )

        if current_retry < max_retries:
            next_retry = current_retry + 1
            countdown = 2**current_retry
            active_retry_stage = "processing_reviews" if fail_stage == "reviews_failed" else "processing_details"
            updated = 1
            if job_record:
                upd_qs = RestaurantJob.objects.filter(id=job_record.id, batch_id=batch_id).exclude(
                    stage__in=("completed", "failed_all_retries", "terminated")
                )
                if task_id:
                    upd_qs = upd_qs.filter(celery_task_id=task_id)
                updated = upd_qs.update(
                    stage=active_retry_stage,
                    retries_count=next_retry,
                    error_message=str(exc),
                    updated_at=timezone.now(),
                )
                if updated == 0:
                    latest_job = RestaurantJob.objects.filter(id=job_record.id, batch_id=batch_id).first()
                    return {
                        "status": (
                            latest_job.stage
                            if latest_job and latest_job.stage in ("completed", "failed_all_retries", "terminated")
                            else "superseded"
                        ),
                        "batch_id": batch_id,
                        "job_id": job_record.id,
                    }

            logger.warning(
                "[CELERY_RETRY] Job %s (%s, phase=%s) failed; retry %d/%d in %ds: %s",
                job_record_id,
                restaurant_url,
                "secondary" if (job_record and job_record.secondary_attempt_done) else "primary",
                next_retry,
                max_retries,
                countdown,
                exc,
            )
            if retry_callback is not None:
                retry_callback(exc, countdown)
            return {"status": "retry", "countdown": countdown, "stage": active_retry_stage, "error": str(exc), "job_id": job_record_id}

        if job_record and job_record.stage in ("completed", "failed_all_retries", "terminated"):
            return {"status": job_record.stage, "batch_id": batch_id, "job_id": job_record.id}
        if job_record and task_id and job_record.celery_task_id and job_record.celery_task_id != task_id:
            return {"status": "superseded", "batch_id": batch_id, "job_id": job_record.id}

        handler = FailedJobsHandler()
        if job_record and not job_record.secondary_attempt_done:
            handler.push_to_failed_queue(job_record, fail_stage=fail_stage, error=str(exc))
        elif job_record:
            handler.handle_final_failure_record(job_record, error=str(exc))
        raise


def run_fair_feeder_logic(jobs_limit: Optional[int] = None) -> Dict[str, Any]:
    """Core backend implementation for `run_fair_feeder` (Beat triggers Producer -> Redis 'zomato')."""
    from scraper_app.views.fair_queue_views import get_configured_max_queue_jobs
    from scraper_app.views.producer_views import (
        UserProducer,
        complete_or_terminate_batch_and_advance,
        reconcile_stale_extraction_reservations,
        start_queued_batch,
    )

    active_batches_qs = ScrapeBatch.objects.filter(
        status__in=["processing_restaurants", "fetching_details"]
    )
    active_batches_count = active_batches_qs.count()
    active_users_count = active_batches_qs.values("user_id").distinct().count()
    pending_db_before = RestaurantJob.objects.filter(
        batch__status="processing_restaurants",
        stage="pending",
        celery_task_id="",
    ).count()

    effective_limit = int(jobs_limit) if jobs_limit is not None else get_configured_max_queue_jobs()
    feed_res = UserProducer.push_pending_batches_to_queue(jobs_limit=effective_limit)

    finalized_batches: List[str] = []
    for batch in ScrapeBatch.objects.filter(
        status="processing_restaurants",
        total_restaurants__gt=0,
        extraction_task_id="",
    ):
        in_flight = RestaurantJob.objects.filter(
            batch=batch,
            stage__in=[
                "pending",
                "queued",
                "processing_details",
                "details_done",
                "processing_reviews",
                "details_failed",
                "reviews_failed",
            ],
        ).exists()
        if not in_flight:
            BaseTask.sync_batch_progress(batch)
            batch.refresh_from_db()
            if (batch.completed_jobs + batch.failed_jobs) >= batch.total_restaurants:
                complete_or_terminate_batch_and_advance(batch, status="completed", delay_seconds=1.0)
                try:
                    from scraper_app.alerts import check_and_alert_batch_status

                    batch.refresh_from_db()
                    check_and_alert_batch_status(batch)
                except Exception:
                    pass
                finalized_batches.append(str(batch.requestid))

    reconcile_stale_extraction_reservations()

    started_batches: List[str] = []
    for q_batch in ScrapeBatch.objects.filter(
        status__in=["queued", "pending"],
        celery_task_id="",
    ).order_by("created_at"):
        user_filter = models.Q(user_id=q_batch.user_id) if q_batch.user_id else models.Q(user__isnull=True)
        has_running = ScrapeBatch.objects.filter(
            user_filter,
            status__in=["processing_restaurants", "fetching_details"],
        ).exists()
        if not has_running:
            res = start_queued_batch(q_batch)
            if res.get("status") == "success":
                started_batches.append(str(q_batch.requestid))

    return {
        "status": "ok",
        "active_users": active_users_count,
        "active_batches": active_batches_count,
        "pending_db_before": pending_db_before,
        "max_queue_jobs": effective_limit,
        "feeder": feed_res,
        "finalized_batches": finalized_batches,
        "started_batches": started_batches,
    }


def run_recover_failed_logic(jobs_limit: Optional[int] = None) -> Dict[str, Any]:
    """Core backend implementation for `recover_failed_restaurant_jobs`."""
    from scraper_app.views.failed_jobs_views import FailedJobsHandler

    return FailedJobsHandler().process_failed_jobs(max_jobs=jobs_limit)


@shared_task(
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
    def _celery_retry(exc: Exception, countdown: int):
        raise self.retry(exc=exc, countdown=countdown)

    return run_extract_urls_logic(
        batch_id=batch_id,
        city=city,
        locations_list=locations_list,
        location_raw=location_raw,
        location_title=location_title,
        max_pages=max_pages,
        explicit_user_id=explicit_user_id,
        push_to_queue=push_to_queue,
        task_id=str(getattr(self.request, "id", "") or ""),
        current_retry=int(getattr(self.request, "retries", 0) or 0),
        max_retries=MAX_JOB_RETRIES,
        retry_callback=_celery_retry,
    )


@shared_task(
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
    def _celery_retry(exc: Exception, countdown: int):
        raise self.retry(exc=exc, countdown=countdown, max_retries=MAX_JOB_RETRIES)

    return run_process_restaurant_logic(
        batch_id=batch_id,
        job_record_id=job_record_id,
        restaurant_url=restaurant_url,
        name=name,
        city=city,
        location=location,
        max_review_pages=max_review_pages,
        resume_stage=resume_stage,
        task_id=str(getattr(self.request, "id", "") or ""),
        current_retry=int(getattr(self.request, "retries", 0) or 0),
        max_retries=MAX_JOB_RETRIES,
        retry_callback=_celery_retry,
    )


@shared_task(
    bind=True,
    name="scraper_app.tasks.run_fair_feeder",
    ignore_result=True,
)
def run_fair_feeder(self, jobs_limit: Optional[int] = None) -> Dict[str, Any]:
    return run_fair_feeder_logic(jobs_limit=jobs_limit)


@shared_task(
    bind=True,
    name="scraper_app.tasks.recover_failed_restaurant_jobs",
)
def recover_failed_restaurant_jobs(self, jobs_limit: Optional[int] = None) -> Dict[str, Any]:
    return run_recover_failed_logic(jobs_limit=jobs_limit)
