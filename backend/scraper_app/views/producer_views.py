"""
views/producer_views.py
Step 4 of Pipeline: Contains complete Producer logic (UserProducer, verify_batch_and_request_ids,
dispatch_scrape_request, push_urls_to_queue, resolve_locations_list, start_queued_batch,
complete_or_terminate_batch_and_advance) alongside DRF APIs (ProducerPushQueueAPIView, StartQueuedBatchAPIView).
"""

import logging
import uuid
from typing import Any, Dict, List, Optional
from django.conf import settings
from django.db import models, transaction
from django.utils import timezone
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from config import SINGLE_QUEUE_NAME
from scraper_app.drf.permissions import IsBatchOwnerOrStaff
from scraper_app.models import LatLongData, RestaurantJob, ScrapeBatch
from scraper_app.serializers.pipeline_serializers import ProducerEnqueueSerializer
from scraper_app.views.base_views import BatchLookupMixin
from scraper_app.views.fair_queue_views import FairQueue, get_celery_broker_connection, get_redis_connection

logger = logging.getLogger("producer")


def verify_batch_and_request_ids(
    batch_id: Optional[Any] = None,
    request_id: Optional[Any] = None,
    user_id: Optional[Any] = None,
    allow_terminal: bool = False,
) -> ScrapeBatch:
    """
    Validates that `batch_id` and `request_id` are valid matching UUIDs,
    confirms the ScrapeBatch exists in PostgreSQL, verifies optional user ownership,
    and checks batch lifecycle status before pushing jobs into a subqueue.
    """
    raw_batch = str(batch_id).strip() if batch_id is not None and str(batch_id).strip() else ""
    raw_req = str(request_id).strip() if request_id is not None and str(request_id).strip() else ""
    if not raw_batch and not raw_req:
        raise ValueError("Both batch_id and request_id are missing.")

    parsed_batch = uuid.UUID(raw_batch) if raw_batch else None
    parsed_req = uuid.UUID(raw_req) if raw_req else None
    if parsed_batch and parsed_req and str(parsed_batch) != str(parsed_req):
        raise ValueError(f"Mismatched batch_id ({parsed_batch}) and request_id ({parsed_req}).")

    verified_uuid = parsed_req or parsed_batch
    batch = ScrapeBatch.objects.filter(requestid=verified_uuid).first()
    if not batch:
        raise ValueError(f"Batch {verified_uuid} not found.")

    if str(batch.batch_id) != str(batch.request_id):
        raise ValueError(f"Inconsistent batch identifiers on record {verified_uuid}.")

    if user_id is not None and getattr(batch, "user_id", None) is not None:
        if int(batch.user_id) != int(user_id):
            raise PermissionError(f"Batch {verified_uuid} does not belong to user {user_id}.")

    if not allow_terminal and batch.status in ("completed", "failed", "terminated"):
        raise ValueError(f"Cannot enqueue jobs into {batch.status} batch {verified_uuid}.")

    return batch


class UserProducer:
    """
    User-scoped Producer facade that verifies `(batch_id, request_id, user_id)` and
    feeds jobs fairly into the single unified `'zomato'` Redis queue via Bounded Fair-Feeder.
    """

    def __init__(
        self,
        user: Optional[Any] = None,
        user_id: Optional[Any] = None,
        connection: Optional[Any] = None,
    ) -> None:
        if user is not None and user_id is None and hasattr(user, "id") and getattr(user, "is_authenticated", False):
            user_id = user.id
        elif isinstance(user, int) and user_id is None:
            user_id = user
            user = None
        self.user = user
        self.user_id = user_id
        self.connection = connection
        self.queue_name = getattr(settings, "SINGLE_QUEUE_NAME", SINGLE_QUEUE_NAME)

    def get_queue(self, isolated: bool = False, batch_id: Optional[Any] = None) -> Any:
        """Returns the unified `'zomato'` FairQueue instance."""
        conn = self.connection or get_redis_connection()
        return FairQueue.resolve_queue(self.queue_name, connection=conn)

    def push_urls_to_queue(self, request_id: str, batch_id: Optional[str] = None) -> Dict[str, Any]:
        """Verifies `(request_id, batch_id)` and triggers Bounded Fair-Feeder into `'zomato'`."""
        return push_urls_to_queue(
            request_id=request_id,
            batch_id=batch_id,
            user_id=self.user_id,
            connection=self.connection,
        )

    @classmethod
    def push_pending_batches_to_queue(
        cls,
        jobs_limit: Optional[int] = None,
        connection: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Called by Celery Beat scheduler to pull pending DB jobs via Producer into `'zomato'`."""
        from scraper_app.views.fair_queue_views import feed_zomato_queue

        logger.info("[PRODUCER] Beat-triggered Producer feeding pending DB jobs into 'zomato' (limit=%s)...", jobs_limit)
        return feed_zomato_queue(connection=connection, max_global_queued=jobs_limit)

    def dispatch_scrape_request(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        """Dispatches a scrape request strictly using this user's dedicated queue and batch ownership."""
        kwargs.setdefault("user", self.user if self.user is not None else self.user_id)
        return dispatch_scrape_request(*args, **kwargs)

    def start_queued_batch(self, queued_batch: Any) -> Dict[str, Any]:
        """Starts a queued batch strictly inside this user's dedicated queue."""
        return start_queued_batch(queued_batch)

    def complete_or_terminate_batch_and_advance(
        self,
        batch: ScrapeBatch,
        status: str = "completed",
        delay_seconds: float = 5.0,
        error_message: str = "",
    ) -> Optional[ScrapeBatch]:
        """Finishes `batch` and advances ONLY the next queued batch owned by the same user."""
        return complete_or_terminate_batch_and_advance(
            batch=batch,
            status=status,
            delay_seconds=delay_seconds,
            error_message=error_message,
        )


def enqueue_pipeline_restaurant_job(
    batch_id: str,
    job_record_id: Optional[int] = None,
    restaurant_url: str = "",
    name: str = "",
    city: str = "",
    location: str = "",
    queue_name: Optional[str] = None,
    retry: Optional[Any] = None,
    **extra_kwargs,
) -> Any:
    """Dispatches a restaurant pipeline Celery task into the unified `'zomato'` queue after batch verification."""
    from scraper_app.tasks import process_restaurant_task

    target_queue = queue_name or FairQueue.get_root_queue_name()
    if not queue_name:
        verify_batch_and_request_ids(batch_id=batch_id, request_id=batch_id, allow_terminal=False)

    async_res = process_restaurant_task.apply_async(
        kwargs={
            "batch_id": str(batch_id),
            "job_record_id": job_record_id,
            "restaurant_url": restaurant_url,
            "name": name,
            "city": city,
            "location": location,
            **extra_kwargs,
        },
        queue=target_queue,
    )
    if job_record_id:
        RestaurantJob.objects.filter(id=job_record_id, stage="pending").update(
            stage="queued",
            celery_task_id=str(async_res.id),
            updated_at=timezone.now(),
        )
        RestaurantJob.objects.filter(id=job_record_id).exclude(stage="pending").update(
            celery_task_id=str(async_res.id),
            updated_at=timezone.now(),
        )
    return async_res


def push_urls_to_queue(
    request_id: str,
    user_id: Optional[Any] = None,
    batch_id: Optional[str] = None,
    connection: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    Verifies `(batch_id, request_id, user_id)` against PostgreSQL, activates `processing_restaurants`
    for pending jobs in `zomato_jobs`, and triggers `feed_zomato_queue()` to feed the bounded
    fair window into the single `'zomato'` Redis queue cleanly across all active users.
    """
    try:
        batch = verify_batch_and_request_ids(
            batch_id=batch_id or request_id,
            request_id=request_id,
            user_id=user_id,
            allow_terminal=False,
        )
    except PermissionError as perm_err:
        logger.warning("[PRODUCER] Ownership check failed for batch %s: %s", request_id, perm_err)
        return {"status": "error", "message": str(perm_err)}
    except ValueError as val_err:
        logger.error("[PRODUCER] Batch/Request verification failed for %s: %s", request_id, val_err)
        return {"status": "error", "message": str(val_err)}

    from scraper_app.views.fair_queue_views import feed_zomato_queue

    root_name = FairQueue.get_root_queue_name()
    conn = connection or get_redis_connection()
    queue = FairQueue.resolve_queue(root_name, connection=conn)
    queue_name = queue.name

    all_jobs_count = RestaurantJob.objects.filter(batch=batch).count()
    pending_qs = RestaurantJob.objects.filter(batch=batch, stage="pending").order_by("id")
    pending_count = pending_qs.count()

    logger.info(
        "[PRODUCER] Staging %d pending / %d total restaurant job(s) for verified batch %s via Bounded Fair-Feeder into '%s'...",
        pending_count,
        all_jobs_count,
        batch.requestid,
        queue_name,
    )

    if all_jobs_count == 0:
        batch.total_restaurants = 0
        batch.save(update_fields=["total_restaurants", "updated_at"])
        complete_or_terminate_batch_and_advance(batch, status="completed", delay_seconds=1.0)
        return {
            "status": "completed",
            "request_id": str(batch.requestid),
            "enqueued_jobs": 0,
            "message": "0 restaurants found for this location.",
        }

    batch.status = "processing_restaurants"
    batch.total_restaurants = all_jobs_count
    batch.save(update_fields=["status", "total_restaurants", "updated_at"])

    feed_res = feed_zomato_queue(connection=conn, batch_id=batch.requestid) if pending_count > 0 else {}
    fed_for_batch = int(feed_res.get("fed_for_target_batch", 0))
    staged_remaining = RestaurantJob.objects.filter(batch=batch, stage="pending", celery_task_id="").count()

    logger.info(
        "[PRODUCER] Fair-feeder pushed %d job(s) for batch %s into '%s' (%d staged in PostgreSQL backlog).",
        fed_for_batch,
        batch.requestid,
        queue_name,
        staged_remaining,
    )

    return {
        "status": "queued",
        "request_id": str(batch.requestid),
        "total_jobs": all_jobs_count,
        "enqueued_jobs": fed_for_batch,
        "staged_jobs": staged_remaining,
        "queue": queue_name,
    }


def resolve_locations_list(
    city: str,
    location_raw: Any,
    is_all_locations: bool,
    request_id: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """Resolves the list of locations to scrape (single locality vs all localities in city)."""
    locations_list: List[Dict[str, Any]] = []
    if is_all_locations:
        if request_id:
            try:
                stored = list(
                    LatLongData.objects.filter(requestid=request_id).exclude(entity_type="all").values(
                        "entity_id",
                        "entity_type",
                        "entity_title",
                        "entity_name",
                        "latitude",
                        "longitude",
                        "place_id",
                        "cell_id",
                        "delivery_subzone_id",
                    )
                )
                if stored:
                    filtered_stored = [
                        s for s in stored
                        if " - " not in str(s.get("entity_title") or s.get("entity_name") or "")
                    ]
                    return filtered_stored if filtered_stored else stored
            except Exception:
                pass

        try:
            stored = list(
                LatLongData.objects.filter(city__iexact=city).exclude(entity_type="all").values(
                    "entity_id",
                    "entity_type",
                    "entity_title",
                    "entity_name",
                    "latitude",
                    "longitude",
                    "place_id",
                    "cell_id",
                    "delivery_subzone_id",
                )
            )
            if stored:
                filtered_stored = [
                    s for s in stored
                    if " - " not in str(s.get("entity_title") or s.get("entity_name") or "")
                ]
                return filtered_stored if filtered_stored else stored
        except Exception:
            pass

        try:
            from scraper_app.views.search_locations_views import extract_locations_and_store

            sugs = extract_locations_and_store(city)
            filtered_sugs = [
                s for s in (sugs or [])
                if " - " not in str(s.get("entity_title") or s.get("entity_name") or "")
            ]
            locations_list = (
                filtered_sugs
                if filtered_sugs
                else sugs
                if sugs
                else [{"entity_title": city, "latitude": None, "longitude": None}]
            )
        except Exception:
            locations_list = [{"entity_title": city, "latitude": None, "longitude": None}]
    else:
        if isinstance(location_raw, dict):
            locations_list = [location_raw]
        else:
            loc_title = str(location_raw or city).strip()
            stored_loc = None
            if request_id:
                stored_loc = LatLongData.objects.filter(requestid=request_id, entity_title__iexact=loc_title).first()
            if not stored_loc and city:
                stored_loc = LatLongData.objects.filter(city__iexact=city, entity_title__iexact=loc_title).first()

            if stored_loc:
                locations_list = [
                    {
                        "entity_id": stored_loc.entity_id,
                        "entity_type": stored_loc.entity_type,
                        "entity_title": stored_loc.entity_title,
                        "entity_name": stored_loc.entity_name,
                        "latitude": float(stored_loc.latitude) if stored_loc.latitude else None,
                        "longitude": float(stored_loc.longitude) if stored_loc.longitude else None,
                        "place_id": stored_loc.place_id,
                        "cell_id": stored_loc.cell_id,
                        "delivery_subzone_id": stored_loc.delivery_subzone_id,
                    }
                ]
            else:
                locations_list = [{"entity_title": loc_title, "latitude": None, "longitude": None}]

    return locations_list


def dispatch_scrape_request(
    city: str,
    location_raw: Any = None,
    selected_fields: Optional[Any] = None,
    force_refresh: bool = False,
    max_pages: Optional[int] = None,
    restaurant_url: Optional[str] = None,
    sync_discovery: bool = False,
    clear_queue: bool = False,
    request_id: Optional[Any] = None,
    user: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    Main Producer Entrypoint (100% Live Scraping):
    1. Resolves requestid (uses provided request_id from location search or creates new UUID).
    2. Stores lat/long with requestid (primary key) in PostgreSQL ('zomato_batches').
    3. Enqueues extract_urls_from_latlongs into user's dedicated queue (or 'zomato').
    4. Returns queued confirmation with request_id immediately.
    """
    city_str = str(city or "").strip()
    rest_url_str = str(restaurant_url or "").strip()

    if not city_str and not rest_url_str:
        return {"status": "error", "message": "City name or restaurant URL is required", "status_code": 400}

    batch_uuid: uuid.UUID
    if isinstance(request_id, uuid.UUID):
        batch_uuid = request_id
    elif isinstance(request_id, str) and request_id.strip():
        try:
            batch_uuid = uuid.UUID(request_id.strip())
        except ValueError:
            batch_uuid = uuid.uuid4()
    elif isinstance(location_raw, dict) and location_raw.get("request_id"):
        try:
            batch_uuid = uuid.UUID(str(location_raw["request_id"]).strip())
        except ValueError:
            batch_uuid = uuid.uuid4()
    else:
        batch_uuid = uuid.uuid4()

    if ScrapeBatch.objects.filter(requestid=batch_uuid).exists():
        batch_uuid = uuid.uuid4()
    batch_id_str = str(batch_uuid)

    is_all_locations = False
    location_title = "All Locations"
    lat: Optional[float] = None
    lon: Optional[float] = None

    if isinstance(location_raw, dict):
        location_title = location_raw.get("entity_title") or location_raw.get("entity_name") or "Selected Location"
        if location_raw.get("entity_type") == "all":
            is_all_locations = True
        try:
            if location_raw.get("latitude") is not None:
                lat = float(location_raw["latitude"])
            if location_raw.get("longitude") is not None:
                lon = float(location_raw["longitude"])
        except (ValueError, TypeError):
            pass
    elif isinstance(location_raw, str) and location_raw.strip():
        location_title = location_raw.strip()
        if location_title.upper() in ("ALL", "ALL LOCATIONS", f"ALL LOCATIONS IN {city_str.upper()}"):
            is_all_locations = True
    elif not rest_url_str:
        is_all_locations = True
        location_title = f"All Locations in {city_str.title()}"

    if (lat is None or lon is None) and not rest_url_str:
        stored_coord = LatLongData.objects.filter(requestid=batch_uuid).exclude(latitude__isnull=True).first()
        if not stored_coord and location_title and city_str:
            stored_coord = (
                LatLongData.objects.filter(city__iexact=city_str, entity_title__iexact=location_title)
                .exclude(latitude__isnull=True)
                .first()
            )
        if not stored_coord and city_str:
            stored_coord = LatLongData.objects.filter(search_query__iexact=city_str).exclude(latitude__isnull=True).first()
        if stored_coord:
            lat = float(stored_coord.latitude) if stored_coord.latitude else None
            lon = float(stored_coord.longitude) if stored_coord.longitude else None

    fields = selected_fields or []
    if isinstance(fields, str):
        fields = [f.strip() for f in fields.split(",") if f.strip()]

    batch_user = None
    batch_user_id = None
    if isinstance(user, int):
        batch_user_id = user
    elif user is not None and getattr(user, "is_authenticated", False):
        batch_user = user
    elif user is not None:
        batch_user = user

    batch_create_kwargs = dict(
        batch_id=batch_uuid,
        request_id=batch_id_str,
        city=city_str or "Direct URL",
        location=location_title if not rest_url_str else "Direct Restaurant URL",
        latitude=lat,
        longitude=lon,
        status="queued",
        progress=0,
        total_restaurants=0,
        completed_jobs=0,
        failed_jobs=0,
        fields_selected=fields,
    )
    if batch_user_id is not None:
        batch_create_kwargs["user_id"] = batch_user_id
    else:
        batch_create_kwargs["user"] = batch_user

    batch = ScrapeBatch.objects.create(**batch_create_kwargs)

    verified_batch = verify_batch_and_request_ids(
        batch_id=batch.batch_id,
        request_id=batch.request_id,
        user_id=batch.user_id,
        allow_terminal=False,
    )
    producer_ctx = UserProducer(user=batch_user, user_id=batch_user_id)
    queue = producer_ctx.get_queue(batch_id=verified_batch.requestid)
    queue_name = queue.name

    if rest_url_str:
        from scraper_app.tasks import process_restaurant_task

        job_record = RestaurantJob.objects.create(
            batch=batch,
            name=city_str or "Restaurant",
            page_url=rest_url_str,
            stage="pending",
        )
        async_res = process_restaurant_task.apply_async(
            kwargs={
                "batch_id": batch_id_str,
                "job_record_id": job_record.id,
                "restaurant_url": rest_url_str,
                "name": city_str or "Restaurant",
                "city": city_str,
                "location": location_title,
                "max_review_pages": 10,
            },
            queue=queue_name,
        )
        task_id = str(async_res.id)
        job_record.celery_task_id = task_id
        job_record.save(update_fields=["celery_task_id", "updated_at"])

        batch.total_restaurants = 1
        batch.celery_task_id = task_id
        batch.save(update_fields=["total_restaurants", "celery_task_id", "updated_at"])

        return {
            "status": "queued",
            "batch_id": batch_id_str,
            "request_id": batch_id_str,
            "cached": False,
            "city": city_str,
            "location": location_title,
            "latitude": lat,
            "longitude": lon,
            "total_restaurants": 1,
            "queue": queue_name,
            "celery_task_id": task_id,
            "message": f"Enqueued single restaurant Celery task into queue '{queue_name}' with UUID requestid {batch_id_str}.",
            "status_code": 200,
        }

    locations_list = resolve_locations_list(city_str, location_raw, is_all_locations, request_id=batch_uuid)
    extraction_queue = FairQueue.get_extraction_queue_name()

    logger.info(
        "[PRODUCER] Enqueueing URL extractor Celery task into queue '%s' for batch %s: city='%s', location='%s' (lat=%s, lon=%s)",
        extraction_queue,
        batch_id_str,
        city_str,
        location_title,
        lat,
        lon,
    )
    from scraper_app.tasks import extract_urls_task

    async_res = extract_urls_task.apply_async(
        kwargs={
            "batch_id": batch_id_str,
            "city": city_str,
            "locations_list": locations_list,
            "location_raw": location_raw,
            "location_title": location_title,
            "max_pages": max_pages,
            "explicit_user_id": batch.user_id,
            "push_to_queue": False,
        },
        queue=extraction_queue,
    )
    ext_task_id = str(async_res.id)
    batch.extraction_task_id = ext_task_id
    batch.save(update_fields=["extraction_task_id", "updated_at"])

    return {
        "status": "queued",
        "batch_id": batch_id_str,
        "request_id": batch_id_str,
        "cached": False,
        "city": city_str,
        "location": location_title,
        "latitude": lat,
        "longitude": lon,
        "total_restaurants": 0,
        "queue": extraction_queue,
        "celery_task_id": ext_task_id,
        "extraction_task_id": ext_task_id,
        "message": f"Enqueued URL extractor Celery task into queue '{extraction_queue}' for '{location_title}' in {city_str}.",
        "status_code": 200,
    }


def start_queued_batch(queued_batch: Any) -> Dict[str, Any]:
    """Transitions a queued batch in PostgreSQL to active and enqueues url_extractor."""
    if not queued_batch:
        return {"status": "error", "message": "Batch is empty"}

    resume_existing_count: Optional[int] = None
    reserved_task_uuid: Optional[str] = None
    batch_id_str = ""
    extraction_queue = FairQueue.get_extraction_queue_name()

    with transaction.atomic():
        if isinstance(queued_batch, (str, uuid.UUID)):
            batch_obj = ScrapeBatch.objects.select_for_update().filter(requestid=queued_batch).first()
            if not batch_obj:
                return {"status": "error", "message": f"Batch {queued_batch} not found"}
            queued_batch = batch_obj
        else:
            queued_batch = ScrapeBatch.objects.select_for_update().filter(requestid=queued_batch.requestid).first()

        if not queued_batch:
            return {"status": "error", "message": "Batch not found"}

        if queued_batch.status in ["processing_restaurants", "fetching_details"]:
            return {
                "status": "already_running",
                "message": f"Batch is already running in status '{queued_batch.status}'",
                "batch_id": str(queued_batch.requestid),
            }

        if queued_batch.status not in ["queued", "pending"]:
            return {
                "status": "already_finished",
                "message": f"Batch is already in status '{queued_batch.status}'",
                "batch_id": str(queued_batch.requestid),
            }

        batch_id_str = str(queued_batch.requestid)
        existing_jobs = RestaurantJob.objects.filter(batch=queued_batch)
        if existing_jobs.exists():
            queued_batch.status = "processing_restaurants"
            queued_batch.started_at = queued_batch.started_at or timezone.now()
            queued_batch.save(update_fields=["status", "started_at", "updated_at"])
            resume_existing_count = existing_jobs.count()
        else:
            if queued_batch.extraction_task_id:
                try:
                    from celery.result import AsyncResult
                    from zomato_scraper.celery import app as celery_app

                    broker_conn = get_celery_broker_connection()
                    ext_q = FairQueue.resolve_queue(extraction_queue, broker_connection=broker_conn)
                    for tid, msg_kwargs in ext_q.get_queued_messages(raise_on_error=True):
                        if tid == queued_batch.extraction_task_id or str(msg_kwargs.get("batch_id") or "") == batch_id_str:
                            return {
                                "status": "success",
                                "message": f"Batch {batch_id_str} already enqueued in '{extraction_queue}'",
                                "batch_id": batch_id_str,
                                "celery_task_id": queued_batch.extraction_task_id,
                            }

                    if AsyncResult(queued_batch.extraction_task_id, app=celery_app).state in ("STARTED", "RETRY"):
                        return {
                            "status": "success",
                            "message": f"Batch {batch_id_str} extraction task already active",
                            "batch_id": batch_id_str,
                            "celery_task_id": queued_batch.extraction_task_id,
                        }
                except Exception as inspect_err:
                    logger.warning(
                        "[PRODUCER] Inspection failed for batch %s extraction_task_id=%s; deferring start: %s",
                        batch_id_str,
                        queued_batch.extraction_task_id,
                        inspect_err,
                    )
                    return {
                        "status": "retry",
                        "message": f"Batch {batch_id_str} queue inspection failed; retrying later",
                        "batch_id": batch_id_str,
                        "celery_task_id": queued_batch.extraction_task_id,
                    }

            reserved_task_uuid = str(uuid.uuid4())
            queued_batch.status = "processing_restaurants"
            queued_batch.started_at = timezone.now()
            queued_batch.extraction_task_id = reserved_task_uuid
            queued_batch.save(update_fields=["status", "started_at", "extraction_task_id", "updated_at"])

    # Publish/feed only after the batch transition above has committed
    if resume_existing_count is not None:
        push_res = push_urls_to_queue(batch_id_str)
        return {
            "status": "success",
            "message": f"Resumed {resume_existing_count} existing jobs for batch {batch_id_str}",
            "batch_id": batch_id_str,
            "enqueued_jobs": push_res.get("enqueued_jobs", 0),
        }

    from scraper_app.tasks import extract_urls_task

    try:
        async_res = extract_urls_task.apply_async(
            kwargs={
                "batch_id": batch_id_str,
                "city": queued_batch.city,
                "location_raw": queued_batch.location,
                "location_title": queued_batch.location,
                "explicit_user_id": queued_batch.user_id,
                "push_to_queue": False,
            },
            task_id=reserved_task_uuid,
            queue=extraction_queue,
        )
    except (ValueError, TypeError, ConnectionRefusedError):
        ScrapeBatch.objects.filter(
            pk=queued_batch.pk,
            status="processing_restaurants",
            extraction_task_id=reserved_task_uuid,
        ).update(status="queued", extraction_task_id="", updated_at=timezone.now())
        raise
    except Exception:
        # Retain reserved_task_uuid for Beat inspection / stale-reservation recovery while returning batch to queued
        ScrapeBatch.objects.filter(
            pk=queued_batch.pk,
            status="processing_restaurants",
            extraction_task_id=reserved_task_uuid,
        ).update(status="queued", updated_at=timezone.now())
        raise

    actual_task_id = str(getattr(async_res, "id", None) or reserved_task_uuid)
    if actual_task_id != reserved_task_uuid:
        ScrapeBatch.objects.filter(
            pk=queued_batch.pk,
            extraction_task_id=reserved_task_uuid,
        ).update(extraction_task_id=actual_task_id, updated_at=timezone.now())
        queued_batch.extraction_task_id = actual_task_id

    return {
        "status": "success",
        "message": f"Started queued batch for {queued_batch.city} ({queued_batch.location})",
        "batch_id": batch_id_str,
        "celery_task_id": queued_batch.extraction_task_id,
    }


def reconcile_stale_extraction_reservations(grace_seconds: int = 180) -> int:
    """
    Releases batches left in `status='processing_restaurants'` with a reserved `extraction_task_id`,
    zero discovered jobs, and no queued/active Celery extraction task after `grace_seconds`.
    """
    cutoff = timezone.now() - timezone.timedelta(seconds=max(1, int(grace_seconds)))
    stale_batches = list(
        ScrapeBatch.objects.filter(
            status="processing_restaurants",
            extraction_task_id__gt="",
            total_restaurants=0,
            updated_at__lt=cutoff,
        )
        .annotate(has_jobs=models.Exists(RestaurantJob.objects.filter(batch_id=models.OuterRef("pk"))))
        .filter(has_jobs=False)
    )
    if not stale_batches:
        return 0

    extraction_queue = FairQueue.get_extraction_queue_name()
    try:
        broker_conn = get_celery_broker_connection()
        queued_pairs = FairQueue.resolve_queue(extraction_queue, broker_connection=broker_conn).get_queued_messages(
            raise_on_error=True
        )
    except Exception:
        return 0

    queued_task_ids = {tid for tid, _ in queued_pairs if tid}
    queued_batch_ids = {str(kw.get("batch_id") or "") for _, kw in queued_pairs if kw.get("batch_id")}

    try:
        from celery.result import AsyncResult
        from zomato_scraper.celery import app as celery_app
    except Exception:
        return 0

    released = 0
    now_ts = timezone.now()
    for batch in stale_batches:
        tid = str(batch.extraction_task_id or "").strip()
        bid = str(batch.requestid)
        if not tid or tid in queued_task_ids or bid in queued_batch_ids:
            continue
        try:
            if AsyncResult(tid, app=celery_app).state in ("STARTED", "RETRY"):
                continue
        except Exception:
            continue
        updated = ScrapeBatch.objects.filter(
            pk=batch.pk,
            status="processing_restaurants",
            extraction_task_id=tid,
            total_restaurants=0,
            updated_at__lt=cutoff,
        ).update(
            status="queued",
            extraction_task_id="",
            updated_at=now_ts,
        )
        if updated:
            released += 1
            logger.warning(
                "[PRODUCER] Released stale extraction reservation for batch %s (missing task %s) back to 'queued'.",
                bid,
                tid,
            )
    return released


def complete_or_terminate_batch_and_advance(
    batch: ScrapeBatch,
    status: str = "completed",
    delay_seconds: float = 5.0,
    error_message: str = "",
) -> Optional[ScrapeBatch]:
    """
    Finishes the batch in PostgreSQL, clears ONLY that batch's subqueue + FinishedJobRegistry
    from Redis (leaving other running batches/users untouched), and advances any queued
    batch belonging strictly to the SAME user.
    """
    now_ts = timezone.now()
    if status == "completed":
        updated = (
            ScrapeBatch.objects.filter(pk=batch.pk)
            .exclude(status__in=["terminated", "failed", "completed"])
            .update(
                status="completed",
                progress=100,
                extraction_task_id="",
                completed_at=batch.completed_at or now_ts,
                updated_at=now_ts,
            )
        )
        batch.refresh_from_db()
        if updated == 0:
            return None
    else:
        update_kwargs: Dict[str, Any] = {
            "status": status,
            "completed_at": batch.completed_at or now_ts,
            "updated_at": now_ts,
        }
        if status in ("failed", "terminated"):
            update_kwargs["extraction_task_id"] = ""
        if error_message:
            update_kwargs["error_message"] = error_message

        exclude_statuses = ["terminated", "failed", "completed"] if status == "failed" else ["terminated", "completed"]
        updated = (
            ScrapeBatch.objects.filter(pk=batch.pk)
            .exclude(status__in=exclude_statuses)
            .update(**update_kwargs)
        )
        batch.refresh_from_db()
        if updated == 0:
            return None

    if status in ("completed", "failed", "terminated"):
        try:
            from scraper_app.views.fair_queue_views import clear_batch_from_zomato_queue, feed_zomato_queue

            clear_batch_from_zomato_queue(
                batch_id=batch.requestid,
                clear_finished=True,
                clear_failed=True,
                clear_started=(status in ("failed", "terminated")),
            )
            feed_zomato_queue()
        except Exception as cleanup_err:
            logger.warning("[PRODUCER] Notice while cleaning batch %s from 'zomato': %s", batch.requestid, cleanup_err)

    return advance_next_queued_batch(batch)


def advance_next_queued_batch(batch: ScrapeBatch) -> Optional[ScrapeBatch]:
    """Starts the oldest queued/pending batch owned by the same user after batch settlement."""
    next_qs = ScrapeBatch.objects.filter(status__in=["queued", "pending"]).exclude(requestid=batch.requestid)
    if getattr(batch, "user_id", None):
        next_qs = next_qs.filter(user_id=batch.user_id)
    else:
        next_qs = next_qs.filter(user__isnull=True)
    next_batch = next_qs.order_by("created_at").first()

    if next_batch:
        logger.info("[PRODUCER] Auto-starting queued batch %s (%s, %s)...", next_batch.requestid, next_batch.city, next_batch.location)
        start_queued_batch(next_batch)
        next_batch.refresh_from_db()
        return next_batch

    return None


class ProducerPushQueueAPIView(BatchLookupMixin, APIView):
    """
    DRF APIView for pushing pending DB RestaurantJob rows into Celery Redis queue ('zomato').
    Chosen APIView because enqueueing Celery tasks into Redis broker and bulk-updating
    celery_task_id in PostgreSQL is an imperative orchestration command, not model CRUD.
    """

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def post(self, request, request_id: str) -> Response:
        batch = self.get_authorized_batch(request, request_id)
        serializer = ProducerEnqueueSerializer(data=request.data or {})
        serializer.is_valid(raise_exception=True)

        owner_id = batch.user_id or request.user.id
        producer = UserProducer(user_id=owner_id)
        res = producer.push_urls_to_queue(request_id=str(batch.requestid), batch_id=str(batch.batch_id))

        if serializer.validated_data.get("start_workers"):
            from scraper_app.tasks import run_fair_feeder

            try:
                run_fair_feeder.apply_async()
            except Exception:
                pass

        status_code = status.HTTP_200_OK if res.get("status") != "error" else status.HTTP_400_BAD_REQUEST
        return Response(res, status=status_code)


class StartQueuedBatchAPIView(BatchLookupMixin, APIView):
    """Explicitly triggers execution of a queued ScrapeBatch via UserProducer."""

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]
    allow_unowned_batch = True

    def post(self, request, request_id: str) -> Response:
        batch = self.get_authorized_batch(request, request_id)
        producer = UserProducer(user_id=batch.user_id or request.user.id)
        res = producer.start_queued_batch(batch)
        status_code = (
            status.HTTP_200_OK
            if res.get("status") in ["success", "already_finished", "already_running"]
            else status.HTTP_400_BAD_REQUEST
        )
        return Response(res, status=status_code)


producer_push_queue_api = ProducerPushQueueAPIView.as_view()
start_queued_batch_api = StartQueuedBatchAPIView.as_view()
