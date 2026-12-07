"""
views/base_task_views.py
Core Worker Task Engine: shared helpers (`get_active_scraper`, `extract_zomato_preloaded_state`,
`check_batch_active`) and the OOP `BaseTask` pipeline (`RestaurantDetailsTask`,
`RestaurantReviewsTask`, `RestaurantPipelineOrchestrator`).
"""

from abc import ABC, abstractmethod
import json
import logging
import re
from typing import Any, Callable, Dict, List, Optional, Tuple

from django.db import models, transaction
from django.utils import timezone

from config import Config
from scraper import ZomatoScraper
from scraper_app.models import RestaurantJob, RestaurantRecord, ScrapeBatch
from scraper_app.views.parser_views import build_delivery_document

logger = logging.getLogger("base_task")

MAX_JOB_RETRIES = 3


def extract_zomato_preloaded_state(html_text: str) -> Optional[Dict[str, Any]]:
    """Extracts window.__PRELOADED_STATE__ JSON embedded inside Zomato HTML pages."""
    if not html_text:
        return None

    patterns = [
        r'window\.__PRELOADED_STATE__\s*=\s*JSON\.parse\((".*?")\);',
        r"window\.__PRELOADED_STATE__\s*=\s*JSON\.parse\(('.*?')\);",
        r"window\.__PRELOADED_STATE__\s*=\s*(\{.*?\});\s*(?:window\.|<\/script>)",
    ]

    for p in patterns:
        m = re.search(p, html_text, re.DOTALL)
        if not m:
            continue
        raw_val = m.group(1).strip()
        if raw_val.startswith(('"', "'")):
            try:
                return json.loads(json.loads(raw_val))
            except Exception:
                pass
        else:
            try:
                return json.loads(raw_val)
            except Exception:
                pass

    return None


def get_active_scraper() -> ZomatoScraper:
    """Instantiate and initialize ZomatoScraper with a fresh CSRF token."""
    scraper = ZomatoScraper(config=Config())
    try:
        scraper.ensure_csrf_token()
    except Exception as exc:
        logger.warning("Could not auto-refresh CSRF token: %s", exc)
    return scraper


def check_batch_active(batch_id: Any, task_desc: str = "") -> bool:
    """Checks if a batch exists and has not been terminated."""
    b_id_str = str(batch_id or "").strip()
    if not b_id_str:
        return True

    batch = ScrapeBatch.objects.filter(requestid=b_id_str).first()
    if not batch:
        logger.info("[CHECK_STATE] Batch %s missing in PostgreSQL. Aborting '%s'.", b_id_str, task_desc)
        return False
    if batch.status == "terminated":
        logger.info("[CHECK_STATE] Batch %s was terminated. Aborting '%s'.", b_id_str, task_desc)
        return False
    return True


class BaseTask(ABC):
    """Base class for worker tasks handling lifecycle checks, job stages, and upserts."""

    task_name: str = "base_task"

    def __init__(self, scraper_factory: Optional[Callable[[], Any]] = None) -> None:
        self.scraper_factory = scraper_factory or get_active_scraper

    def acquire_scraper(self, scraper: Optional[Any] = None) -> Any:
        return scraper if scraper is not None else self.scraper_factory()

    @staticmethod
    def normalize_url_path(restaurant_url: str) -> str:
        clean_path = re.sub(r"^https?://[^/]+", "", str(restaurant_url or "").strip())
        if clean_path and not clean_path.startswith("/"):
            clean_path = f"/{clean_path}"
        return clean_path

    @staticmethod
    def get_current_celery_task_id() -> str:
        try:
            from celery import current_task

            if current_task and getattr(current_task, "request", None):
                return str(current_task.request.id or "")
        except Exception:
            pass
        return ""

    @staticmethod
    def load_batch_and_job(
        batch_id: str,
        job_record_id: Optional[int],
        restaurant_url: str,
        name: str = "",
    ) -> Tuple[Optional[ScrapeBatch], Optional[RestaurantJob]]:
        batch = ScrapeBatch.objects.filter(requestid=batch_id).first()
        if not batch:
            return None, None

        job_record = RestaurantJob.objects.filter(id=job_record_id, batch=batch).first() if job_record_id else None
        if not job_record and restaurant_url:
            job_record = RestaurantJob.objects.filter(batch=batch, page_url=restaurant_url).first()
        if not job_record:
            job_record = RestaurantJob.objects.create(
                batch=batch,
                name=name or "Restaurant",
                page_url=restaurant_url,
                stage="pending",
            )
        return batch, job_record

    @staticmethod
    def verify_batch_active(batch: ScrapeBatch, task_desc: str = "") -> bool:
        return check_batch_active(batch.requestid, task_desc)

    @staticmethod
    def update_job_stage(
        job_record: RestaurantJob,
        stage: str,
        error_message: Optional[str] = None,
        exclude_stages: Optional[Tuple[str, ...]] = None,
        expected_celery_task_id: Optional[str] = None,
        **extra_fields: Any,
    ) -> bool:
        now_ts = timezone.now()
        updates: Dict[str, Any] = {"stage": stage, "updated_at": now_ts}
        if error_message is not None:
            updates["error_message"] = error_message
        for field_name, value in extra_fields.items():
            updates[field_name] = value

        if exclude_stages or expected_celery_task_id:
            qs = RestaurantJob.objects.filter(pk=job_record.pk)
            if exclude_stages:
                qs = qs.exclude(stage__in=exclude_stages)
            if expected_celery_task_id:
                qs = qs.filter(
                    models.Q(celery_task_id=expected_celery_task_id) | models.Q(celery_task_id="")
                )
            updated = qs.update(**updates)
            if updated == 0:
                try:
                    job_record.refresh_from_db()
                except RestaurantJob.DoesNotExist:
                    pass
                return False
            for k, v in updates.items():
                if k != "updated_at":
                    setattr(job_record, k, v)
            return True

        update_cols = ["stage", "updated_at"]
        job_record.stage = stage
        if error_message is not None:
            job_record.error_message = error_message
            update_cols.append("error_message")
        for field_name, value in extra_fields.items():
            setattr(job_record, field_name, value)
            if field_name not in update_cols:
                update_cols.append(field_name)
        job_record.save(update_fields=update_cols)
        return True

    @staticmethod
    def upsert_restaurant_record(
        batch: ScrapeBatch,
        clean_path: str,
        record_defaults: Dict[str, Any],
    ) -> RestaurantRecord:
        with transaction.atomic():
            existing_records = list(
                RestaurantRecord.objects.select_for_update()
                .filter(requestid=batch, pageurl=clean_path)
                .order_by("id")
            )
            if existing_records:
                restaurant_record = existing_records[0]
                if len(existing_records) > 1:
                    RestaurantRecord.objects.filter(id__in=[r.id for r in existing_records[1:]]).delete()
                for field, value in record_defaults.items():
                    setattr(restaurant_record, field, value)
                restaurant_record.save()
                return restaurant_record

            return RestaurantRecord.objects.create(
                requestid=batch,
                pageurl=clean_path,
                **record_defaults,
            )

    @staticmethod
    def sync_batch_progress(batch: ScrapeBatch) -> ScrapeBatch:
        from django.db.models import Sum

        batch.refresh_from_db()
        batch.completed_jobs = RestaurantJob.objects.filter(batch=batch, stage="completed").count()
        batch.failed_jobs = RestaurantJob.objects.filter(batch=batch, stage="failed_all_retries").count()
        batch.scraped_details = RestaurantRecord.objects.filter(requestid=batch).count()
        agg = RestaurantRecord.objects.filter(requestid=batch).aggregate(total_reviews_sum=Sum("total_reviews"))
        batch.scraped_reviews = int(agg.get("total_reviews_sum") or 0)

        tot = batch.total_restaurants or 1
        done_count = batch.completed_jobs + batch.failed_jobs
        batch.progress = min(100, int((done_count / tot) * 100))
        batch.save(
            update_fields=[
                "progress",
                "completed_jobs",
                "failed_jobs",
                "scraped_details",
                "scraped_reviews",
                "updated_at",
            ]
        )
        return batch

    @abstractmethod
    def execute(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        """Executes this task unit and returns a structured result dict."""


class RestaurantDetailsTask(BaseTask):
    """Phase 1: fetches and verifies restaurant metadata/details."""

    task_name = "restaurant_details_task"

    def execute(
        self,
        job_record: RestaurantJob,
        clean_path: str,
        scraper: Any,
        fallback_name: str = "",
        max_retries: int = 3,
        celery_task_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        from scraper_app.views import restaurant_views

        current_tid = celery_task_id or self.get_current_celery_task_id()
        if not self.update_job_stage(
            job_record,
            "processing_details",
            exclude_stages=("completed", "failed_all_retries", "terminated"),
            expected_celery_task_id=current_tid or None,
        ):
            return {
                "status": job_record.stage,
                "stage": job_record.stage,
                "details": None,
                "restaurant_id": job_record.restaurant_id,
                "skipped": True,
            }
        restaurant_details_raw, fetched_id, res_name = restaurant_views.extract_restaurant_details(
            restaurant_url=clean_path,
            scraper=scraper,
            max_retries=max_retries,
        )

        if not restaurant_details_raw:
            self.update_job_stage(
                job_record,
                "details_failed",
                error_message="Failed to fetch restaurant details from API and HTML fallback.",
                exclude_stages=("completed", "failed_all_retries", "terminated"),
                expected_celery_task_id=current_tid or None,
            )
            return {
                "status": "failed",
                "stage": "details_failed",
                "details": None,
                "restaurant_id": job_record.restaurant_id,
            }

        restaurant_id = fetched_id or job_record.restaurant_id
        chosen_name = res_name or job_record.name or fallback_name or "Restaurant"
        if chosen_name.strip().lower() == "restaurant" and job_record.name and job_record.name.lower() != "restaurant":
            chosen_name = job_record.name

        extra: Dict[str, Any] = {"name": chosen_name}
        if fetched_id:
            extra["restaurant_id"] = fetched_id

        if not self.update_job_stage(
            job_record,
            "details_done",
            exclude_stages=("completed", "failed_all_retries", "terminated"),
            expected_celery_task_id=current_tid or None,
            **extra,
        ):
            return {
                "status": job_record.stage,
                "stage": job_record.stage,
                "details": None,
                "restaurant_id": restaurant_id,
                "skipped": True,
            }
        return {
            "status": "success",
            "stage": "details_done",
            "details": restaurant_details_raw,
            "restaurant_id": restaurant_id,
        }


class RestaurantReviewsTask(BaseTask):
    """Phase 2: fetches and verifies customer reviews."""

    task_name = "restaurant_reviews_task"

    def execute(
        self,
        batch: ScrapeBatch,
        job_record: RestaurantJob,
        clean_path: str,
        restaurant_id: Optional[int],
        scraper: Any,
        max_review_pages: Optional[int] = 10,
        celery_task_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        from scraper_app.views import review_views

        current_tid = celery_task_id or self.get_current_celery_task_id()
        if not self.update_job_stage(
            job_record,
            "processing_reviews",
            exclude_stages=("completed", "failed_all_retries", "terminated"),
            expected_celery_task_id=current_tid or None,
        ):
            return {"status": job_record.stage, "reviews": [], "skipped": True}
        reviews_list: List[Dict[str, Any]] = []

        if restaurant_id and (max_review_pages is None or max_review_pages > 0):
            try:
                reviews_list = review_views.extract_restaurant_reviews(
                    restaurant_id=restaurant_id,
                    page_url=clean_path,
                    max_review_pages=max_review_pages,
                    scraper=scraper,
                    batch_requestid=batch.requestid,
                    job_record=job_record,
                )
            except Exception as rev_exc:
                self.update_job_stage(
                    job_record,
                    "reviews_failed",
                    error_message=str(rev_exc),
                    exclude_stages=("completed", "failed_all_retries", "terminated"),
                    expected_celery_task_id=current_tid or None,
                )
                raise

        return {"status": "success", "reviews": reviews_list}


class RestaurantPipelineOrchestrator(BaseTask):
    """
    Executes a restaurant job according to its status:
    - `reviews` / `reviews_failed` (with known restaurant_id): skips details and resumes reviews.
    - Otherwise: runs details -> reviews -> delivery parsing -> PostgreSQL upsert.
    """

    task_name = "restaurant_pipeline_orchestrator"

    def __init__(
        self,
        scraper_factory: Optional[Callable[[], Any]] = None,
        post_completion_callback: Optional[Callable[[ScrapeBatch], int]] = None,
    ) -> None:
        super().__init__(scraper_factory=scraper_factory)
        self.details_task = RestaurantDetailsTask(scraper_factory=self.scraper_factory)
        self.reviews_task = RestaurantReviewsTask(scraper_factory=self.scraper_factory)
        self.post_completion_callback = post_completion_callback

    def execute(
        self,
        batch_id: str,
        job_record_id: int,
        restaurant_url: str,
        name: str = "",
        city: str = "",
        location: str = "",
        max_review_pages: Optional[int] = 10,
        resume_stage: Optional[str] = None,
        celery_task_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        celery_task_id = celery_task_id or self.get_current_celery_task_id()
        scraper = self.acquire_scraper()

        batch, job_record = self.load_batch_and_job(
            batch_id=batch_id,
            job_record_id=job_record_id,
            restaurant_url=restaurant_url,
            name=name,
        )
        if not batch or not job_record:
            logger.error("[BASE_TASK] Batch %s does not exist. Aborting.", batch_id)
            return {"status": "cancelled", "message": "Batch was deleted or cancelled."}

        if not self.verify_batch_active(batch, f"Pipeline execution for {restaurant_url}"):
            self.update_job_stage(job_record, "terminated", exclude_stages=("completed",))
            return {"status": "terminated", "job_id": job_record.id}

        now_ts = timezone.now()
        if (
            celery_task_id
            and job_record.celery_task_id
            and job_record.celery_task_id not in (celery_task_id, f"claiming:{celery_task_id}")
            and job_record.stage not in ("pending", "queued")
        ):
            return {
                "status": (
                    job_record.stage
                    if job_record.stage in ("completed", "failed_all_retries", "terminated")
                    else "superseded"
                ),
                "job_id": job_record.id,
                "skipped": True,
            }
        entry_updates: Dict[str, Any] = {"updated_at": now_ts}
        if celery_task_id:
            entry_updates["celery_task_id"] = celery_task_id
        if not job_record.started_at:
            entry_updates["started_at"] = now_ts
        if len(entry_updates) > 1:
            entry_qs = RestaurantJob.objects.filter(pk=job_record.pk, batch=batch).exclude(
                stage__in=("completed", "failed_all_retries", "terminated")
            )
            if celery_task_id:
                entry_qs = entry_qs.filter(
                    models.Q(celery_task_id=celery_task_id)
                    | models.Q(celery_task_id=f"claiming:{celery_task_id}")
                    | models.Q(celery_task_id="")
                    | models.Q(stage__in=("pending", "queued"))
                )
            if entry_qs.update(**entry_updates) == 0:
                job_record.refresh_from_db()
                return {
                    "status": (
                        job_record.stage
                        if job_record.stage in ("completed", "failed_all_retries", "terminated")
                        else "superseded"
                    ),
                    "job_id": job_record.id,
                    "skipped": True,
                }
            if celery_task_id:
                job_record.celery_task_id = celery_task_id
            if not job_record.started_at:
                job_record.started_at = now_ts

        clean_path = self.normalize_url_path(restaurant_url)
        restaurant_details_raw: Optional[Dict[str, Any]] = None
        restaurant_id: Optional[int] = job_record.restaurant_id

        should_skip_details = (resume_stage in ("reviews", "reviews_failed", "details_done", "processing_reviews")) and bool(restaurant_id)
        if should_skip_details:
            existing_rec = RestaurantRecord.objects.filter(requestid=batch, pageurl=clean_path).first()
            raw_payload = existing_rec.raw_data if existing_rec and isinstance(existing_rec.raw_data, dict) else {}
            cached_details = raw_payload.get("restaurant_details") or raw_payload.get("details")
            if isinstance(cached_details, dict) and cached_details:
                restaurant_details_raw = cached_details
            elif existing_rec is not None or resume_stage in ("reviews", "reviews_failed", "processing_reviews"):
                # Missing/empty cached details on existing record or review resume: re-fetch details to avoid empty metadata upsert
                should_skip_details = False

        if not should_skip_details:
            details_res = self.details_task.execute(
                job_record=job_record,
                clean_path=clean_path,
                scraper=scraper,
                fallback_name=name,
                max_retries=3,
                celery_task_id=celery_task_id,
            )
            if details_res.get("skipped"):
                return {
                    "status": details_res.get("status", job_record.stage),
                    "job_id": job_record.id,
                    "skipped": True,
                }
            if details_res["status"] != "success":
                return {"status": "failed", "stage": details_res["stage"], "job_id": job_record.id}
            restaurant_details_raw = details_res["details"]
            restaurant_id = details_res["restaurant_id"]
            # Fence details-done stage + raw checkpoint record together atomically before reviews
            cp_name = job_record.name or name or "Restaurant"
            with transaction.atomic():
                cp_batch = ScrapeBatch.objects.select_for_update().filter(pk=batch.pk).first()
                if not cp_batch or cp_batch.status == "terminated":
                    self.update_job_stage(job_record, "terminated", exclude_stages=("completed",))
                    return {"status": "terminated", "job_id": job_record.id}

                locked_cp_job = (
                    RestaurantJob.objects.select_for_update()
                    .filter(pk=job_record.pk, batch=cp_batch)
                    .first()
                )
                if (
                    not locked_cp_job
                    or locked_cp_job.stage in ("completed", "failed_all_retries", "terminated")
                    or (
                        celery_task_id
                        and locked_cp_job.celery_task_id
                        and locked_cp_job.celery_task_id != celery_task_id
                    )
                ):
                    outcome_status = (
                        locked_cp_job.stage
                        if (locked_cp_job and locked_cp_job.stage in ("completed", "failed_all_retries", "terminated"))
                        else "superseded"
                    )
                    return {"status": outcome_status, "job_id": job_record.id, "skipped": True}

                locked_cp_job.stage = "details_done"
                locked_cp_job.name = cp_name
                if restaurant_id:
                    locked_cp_job.restaurant_id = restaurant_id
                locked_cp_job.save(update_fields=["stage", "name", "restaurant_id", "updated_at"])
                job_record = locked_cp_job

                self.upsert_restaurant_record(
                    batch=cp_batch,
                    clean_path=clean_path,
                    record_defaults={
                        "restaurant_id": restaurant_id,
                        "name": cp_name,
                        "city": city,
                        "location": location,
                        "status": "details_done",
                        "raw_data": {
                            "restaurant_details": restaurant_details_raw or {},
                            "page_url": clean_path,
                        },
                    },
                )

        reviews_res = self.reviews_task.execute(
            batch=batch,
            job_record=job_record,
            clean_path=clean_path,
            restaurant_id=restaurant_id,
            scraper=scraper,
            max_review_pages=max_review_pages,
            celery_task_id=celery_task_id,
        )
        if reviews_res.get("skipped"):
            return {"status": reviews_res.get("status", job_record.stage), "job_id": job_record.id, "skipped": True}
        if not self.verify_batch_active(batch, f"Before record upsert for {clean_path}"):
            self.update_job_stage(job_record, "terminated", exclude_stages=("completed",))
            return {"status": "terminated", "job_id": job_record.id}
        reviews_list = reviews_res["reviews"]

        delivery_doc = build_delivery_document(
            restaurant_id=restaurant_id or job_record.id,
            detail_data=restaurant_details_raw or {},
            reviews_data={"reviews": reviews_list},
            city=city,
            location=location,
        ) or {}

        raw_combined_payload = {
            "restaurant_details": restaurant_details_raw or {},
            "reviews": reviews_list,
            "page_url": clean_path,
            "scraped_at": timezone.localtime().isoformat(),
        }

        final_doc_name = delivery_doc.get("name") or job_record.name or name or "Restaurant"
        if final_doc_name.strip().lower() == "restaurant" and job_record.name and job_record.name.lower() != "restaurant":
            final_doc_name = job_record.name

        record_defaults = {
            "restaurant_id": restaurant_id,
            "name": final_doc_name,
            "city": city,
            "location": location,
            "status": "completed",
            "address": delivery_doc.get("address", ""),
            "phone_number": delivery_doc.get("phone_numbers", ""),
            "timing": delivery_doc.get("timing", ""),
            "rating": delivery_doc.get("rating", ""),
            "votes": delivery_doc.get("votes") or 0,
            "cuisines": delivery_doc.get("cuisines", ""),
            "costof_two": delivery_doc.get("average_cost_for_two") or delivery_doc.get("cost_for_two", ""),
            "canonical_url": delivery_doc.get("canonical_url", ""),
            "total_reviews": len(reviews_list),
            "reviews": reviews_list,
            "raw_data": raw_combined_payload,
            "delivery_document": delivery_doc,
        }

        with transaction.atomic():
            fresh_batch = ScrapeBatch.objects.select_for_update().filter(pk=batch.pk).first()
            if not fresh_batch or fresh_batch.status == "terminated":
                self.update_job_stage(job_record, "terminated", exclude_stages=("completed",))
                return {"status": "terminated", "job_id": job_record.id}

            locked_job = (
                RestaurantJob.objects.select_for_update()
                .filter(pk=job_record.pk, batch=fresh_batch)
                .first()
            )
            if (
                not locked_job
                or locked_job.stage in ("completed", "failed_all_retries", "terminated")
                or (
                    celery_task_id
                    and locked_job.celery_task_id
                    and locked_job.celery_task_id != celery_task_id
                )
            ):
                outcome_status = (
                    locked_job.stage
                    if (locked_job and locked_job.stage in ("completed", "failed_all_retries", "terminated"))
                    else "superseded"
                )
                return {"status": outcome_status, "job_id": job_record.id, "skipped": True}

            locked_job.stage = "completed"
            locked_job.completed_at = timezone.now()
            locked_job.save(update_fields=["stage", "completed_at", "updated_at"])
            job_record = locked_job

            restaurant_record = self.upsert_restaurant_record(
                batch=fresh_batch,
                clean_path=clean_path,
                record_defaults=record_defaults,
            )
        batch = self.sync_batch_progress(batch)

        if self.post_completion_callback:
            self.post_completion_callback(batch)

        logger.info(
            "[BASE_TASK] Completed job %d (%s) -> zomato_restaurants ID=%s (Progress: %d%%)",
            job_record.id,
            clean_path,
            restaurant_record.id,
            batch.progress,
        )

        return {
            "status": "success",
            "job_id": job_record.id,
            "restaurant_id": restaurant_id,
            "restaurant_record_id": restaurant_record.id,
            "reviews_count": len(reviews_list),
        }
