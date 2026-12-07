"""
views/fair_queue_views.py
Bounded Fair-Feeder Engine for the `'zomato'` Celery Redis queue:
- Single active user gets all slots (default `ZOMATO_FAIR_MAX_GLOBAL_QUEUED = 40`).
- N active users divide the configured slots equally (`limit // N` + rotating remainder).
- Runtime limit can be manually adjusted from the dashboard (stored in Redis `zomato:fair_feeder:max_jobs`).
- Pending `RestaurantJob` rows stay in PostgreSQL (`stage='pending', celery_task_id=''`)
  until fed round-robin into Celery queue `'zomato'`.
- Failed jobs after 3 primary retries live in `'zomato_failed'` until Beat re-dispatches them.
"""

import base64
import json
import logging
import uuid
from typing import Any, Dict, List, Optional, Set, Tuple

from django.conf import settings
from django.db import models, transaction
from django.utils import timezone
from redis import Redis
from rest_framework import permissions
from rest_framework.response import Response
from rest_framework.views import APIView

from config import SINGLE_QUEUE_NAME
from scraper_app.drf.permissions import IsSuperUser, is_staff_or_superuser

logger = logging.getLogger("fair_queue")

FAIR_FEEDER_LOCK_KEY = "zomato:fair_feeder:lock"
FAIR_FEEDER_CONFIG_LOCK_KEY = "zomato:fair_feeder:config_lock"
FAIR_FEEDER_CURSOR_KEY = "zomato:fair_feeder:last_user"
FAIR_FEEDER_MAX_JOBS_KEY = "zomato:fair_feeder:max_jobs"
FAIR_FEEDER_MAX_JOBS_OWNER_KEY = "zomato:fair_feeder:max_jobs_owner"

_ROLLBACK_MAX_JOBS_LUA = """
if redis.call("GET", KEYS[2]) == ARGV[1] then
    if ARGV[2] == "__DELETE__" then
        redis.call("DEL", KEYS[1])
    else
        redis.call("SET", KEYS[1], ARGV[2])
    end
    redis.call("DEL", KEYS[2])
    return 1
end
return 0
"""
FAIR_CURSOR_KEY = FAIR_FEEDER_CURSOR_KEY

DEFAULT_FAIR_MAX_GLOBAL_QUEUED = 40
MIN_MANUAL_QUEUE_JOBS = 1
MAX_MANUAL_QUEUE_JOBS = 500


def get_redis_connection(db: Optional[int] = None) -> Redis:
    """Returns a Redis client for locks, cursors, and alert deduplication."""
    host = getattr(settings, "REDIS_HOST", "127.0.0.1")
    port = int(getattr(settings, "REDIS_PORT", 6379))
    password = getattr(settings, "REDIS_PASSWORD", None)
    target_db = int(db if db is not None else getattr(settings, "REDIS_DB", 1))
    return Redis(host=host, port=port, db=target_db, password=password)


def get_celery_broker_connection() -> Redis:
    """Returns a Redis client connected to the Celery broker logical database."""
    broker_url = getattr(settings, "CELERY_BROKER_URL", "") or ""
    if broker_url.startswith(("redis://", "rediss://")):
        try:
            return Redis.from_url(broker_url)
        except Exception:
            pass
    return get_redis_connection(db=int(getattr(settings, "CELERY_REDIS_DB", 3)))


def _decode_redis_text(raw: Any) -> str:
    if raw is None:
        return ""
    return raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)


def _parse_celery_message(raw_payload: Any) -> Tuple[str, Dict[str, Any]]:
    """Extracts `(task_id, kwargs_dict)` from a Celery/Kombu Redis list payload."""
    try:
        envelope = json.loads(_decode_redis_text(raw_payload))
        headers = envelope.get("headers") or {}
        task_id = str(headers.get("id") or "")
        body_raw = envelope.get("body") or ""
        props = envelope.get("properties") or {}
        if body_raw and props.get("body_encoding") == "base64":
            body_raw = base64.b64decode(body_raw).decode("utf-8", errors="replace")
        body_parsed = json.loads(body_raw) if isinstance(body_raw, str) and body_raw else body_raw
        kwargs_dict: Dict[str, Any] = {}
        if isinstance(body_parsed, (list, tuple)) and len(body_parsed) >= 2 and isinstance(body_parsed[1], dict):
            kwargs_dict = body_parsed[1]
        return task_id, kwargs_dict
    except Exception:
        return "", {}


class FairQueue:
    """Celery-backed queue facade for Redis broker inspection and batch cleanup."""

    def __init__(
        self,
        name: Optional[str] = None,
        connection: Optional[Redis] = None,
        broker_connection: Optional[Redis] = None,
    ) -> None:
        self.name = str(name or self.get_root_queue_name()).strip() or "zomato"
        self.key = self.name
        self.connection = connection or get_redis_connection()
        self.broker_connection = broker_connection or get_celery_broker_connection()

    @classmethod
    def get_root_queue_name(cls) -> str:
        return (
            getattr(settings, "CELERY_RESTAURANT_QUEUE", None)
            or getattr(settings, "SINGLE_QUEUE_NAME", SINGLE_QUEUE_NAME)
            or "zomato"
        )

    @classmethod
    def get_extraction_queue_name(cls) -> str:
        return getattr(settings, "CELERY_EXTRACTION_QUEUE", "zomato_extraction")

    @classmethod
    def get_scheduler_queue_name(cls) -> str:
        return getattr(settings, "CELERY_SCHEDULER_QUEUE", "zomato_scheduler")

    @classmethod
    def get_failed_queue_name(cls) -> str:
        return getattr(settings, "CELERY_FAILED_QUEUE", "zomato_failed")

    @classmethod
    def resolve_queue(
        cls,
        queue_name: Optional[str] = None,
        connection: Optional[Redis] = None,
        broker_connection: Optional[Redis] = None,
    ) -> "FairQueue":
        root = cls.get_root_queue_name()
        clean_name = str(queue_name or root).strip() or root
        return cls(name=clean_name, connection=connection, broker_connection=broker_connection)

    @property
    def count(self) -> int:
        try:
            return int(self.broker_connection.llen(self.name))
        except Exception:
            return 0

    def __len__(self) -> int:
        return self.count

    def is_empty(self) -> bool:
        return self.count == 0

    def empty(self) -> int:
        try:
            return int(self.broker_connection.delete(self.name))
        except Exception:
            return 0

    def get_queued_messages(self, raise_on_error: bool = False) -> List[Tuple[str, Dict[str, Any]]]:
        try:
            raw_items = self.broker_connection.lrange(self.name, 0, -1)
        except Exception:
            if raise_on_error:
                raise
            return []
        return [_parse_celery_message(item) for item in raw_items]


def _owner_token(owner_id: Optional[int]) -> str:
    return str(owner_id) if owner_id is not None else "anon"


def _rotate_owners(owners: List[Optional[int]], last_token: str) -> List[Optional[int]]:
    if not owners or not last_token or last_token not in [_owner_token(o) for o in owners]:
        return owners
    idx = [_owner_token(o) for o in owners].index(last_token)
    return owners[idx + 1 :] + owners[: idx + 1]


def get_configured_max_queue_jobs(connection: Optional[Redis] = None) -> int:
    """Returns configured max queued jobs from Redis (or `PeriodicTask` kwargs), else `40`."""
    default_cap = int(getattr(settings, "ZOMATO_FAIR_MAX_GLOBAL_QUEUED", DEFAULT_FAIR_MAX_GLOBAL_QUEUED))
    try:
        conn = connection or get_redis_connection()
        raw = conn.get(FAIR_FEEDER_MAX_JOBS_KEY)
        if raw is not None:
            parsed = int(_decode_redis_text(raw))
            if MIN_MANUAL_QUEUE_JOBS <= parsed <= MAX_MANUAL_QUEUE_JOBS:
                return parsed
    except Exception:
        pass
    try:
        from django_celery_beat.models import PeriodicTask

        raw_kwargs = (
            PeriodicTask.objects.filter(name="fair-feeder-every-1-minute")
            .values_list("kwargs", flat=True)
            .first()
        )
        if raw_kwargs:
            parsed_kw = json.loads(raw_kwargs)
            if isinstance(parsed_kw, dict) and parsed_kw.get("jobs_limit") is not None:
                val = int(parsed_kw["jobs_limit"])
                if MIN_MANUAL_QUEUE_JOBS <= val <= MAX_MANUAL_QUEUE_JOBS:
                    return val
    except Exception:
        pass
    return default_cap


def set_configured_max_queue_jobs(max_jobs: Optional[int], connection: Optional[Redis] = None) -> int:
    """Stores or resets the manual queue limit in Redis and `PeriodicTask.kwargs` atomically."""
    default_cap = int(getattr(settings, "ZOMATO_FAIR_MAX_GLOBAL_QUEUED", DEFAULT_FAIR_MAX_GLOBAL_QUEUED))
    conn = connection or get_redis_connection()
    target = default_cap if max_jobs is None else max(MIN_MANUAL_QUEUE_JOBS, min(int(max_jobs), MAX_MANUAL_QUEUE_JOBS))
    config_lock = conn.lock(FAIR_FEEDER_CONFIG_LOCK_KEY, timeout=10, blocking_timeout=2)
    locked = False
    try:
        try:
            locked = bool(config_lock.acquire(blocking=True))
        except Exception:
            locked = False
        if not locked:
            raise RuntimeError("Concurrent queue limit update in progress; retry shortly.")

        from django_celery_beat.models import PeriodicTask

        writer_token = str(uuid.uuid4())
        with transaction.atomic():
            pt = PeriodicTask.objects.select_for_update().filter(name="fair-feeder-every-1-minute").first()
            if pt:
                kw = json.loads(pt.kwargs or "{}")
                if not isinstance(kw, dict):
                    kw = {}
                committed_prev = (
                    str(kw["jobs_limit"])
                    if kw.get("jobs_limit") is not None
                    else None
                )
                if max_jobs is None:
                    kw.pop("jobs_limit", None)
                else:
                    kw["jobs_limit"] = target
                pt.kwargs = json.dumps(kw)
                pt.save(update_fields=["kwargs", "date_changed"])
            else:
                committed_prev = conn.get(FAIR_FEEDER_MAX_JOBS_KEY)

            # Update Redis only after PostgreSQL save succeeds inside the lock & transaction
            pipe = conn.pipeline()
            pipe.set(FAIR_FEEDER_MAX_JOBS_OWNER_KEY, writer_token)
            if max_jobs is None:
                pipe.delete(FAIR_FEEDER_MAX_JOBS_KEY)
            else:
                pipe.set(FAIR_FEEDER_MAX_JOBS_KEY, str(target))
            try:
                pipe.execute()
            except Exception:
                restore_arg = b"__DELETE__" if committed_prev is None else committed_prev
                conn.eval(
                    _ROLLBACK_MAX_JOBS_LUA,
                    2,
                    FAIR_FEEDER_MAX_JOBS_KEY,
                    FAIR_FEEDER_MAX_JOBS_OWNER_KEY,
                    writer_token,
                    restore_arg,
                )
                raise
    finally:
        if locked:
            try:
                config_lock.release()
            except Exception:
                pass
    return target


def _release_orphaned_pending_jobs(
    broker_connection: Redis,
    root_name: str,
    grace_seconds: int = 180,
) -> int:
    """Clears stale `celery_task_id` on orphaned queued/pending rows missing from Redis `'zomato'`."""
    from scraper_app.models import RestaurantJob

    cutoff = timezone.now() - timezone.timedelta(seconds=max(1, int(grace_seconds)))
    stale_candidates = list(
        RestaurantJob.objects.filter(
            batch__status="processing_restaurants",
            stage__in=["pending", "queued"],
            celery_task_id__gt="",
            updated_at__lt=cutoff,
        ).only("id", "celery_task_id", "updated_at")
    )
    if not stale_candidates:
        return 0

    try:
        queued_ids = {
            tid
            for tid, _ in FairQueue(root_name, broker_connection=broker_connection).get_queued_messages(raise_on_error=True)
            if tid
        }
    except Exception:
        return 0

    try:
        from celery.result import AsyncResult
        from zomato_scraper.celery import app as celery_app
    except Exception:
        AsyncResult = None
        celery_app = None

    active_task_ids: Optional[Set[str]] = None
    inspect_checked = False

    def _get_active_task_ids() -> Optional[Set[str]]:
        nonlocal active_task_ids, inspect_checked
        if inspect_checked:
            return active_task_ids
        inspect_checked = True
        if celery_app is None:
            return None
        try:
            active_map = celery_app.control.inspect(timeout=2.0).active()
            if isinstance(active_map, dict) and active_map:
                active_task_ids = {
                    str(task.get("id"))
                    for tasks in active_map.values()
                    for task in (tasks or [])
                    if isinstance(task, dict) and task.get("id")
                }
        except Exception:
            active_task_ids = None
        return active_task_ids

    released_pairs: List[Tuple[int, str]] = []
    for job in stale_candidates:
        tid = str(job.celery_task_id or "").strip()
        if not tid:
            continue
        lookup_tid = tid[len("claiming:") :] if tid.startswith("claiming:") else tid
        if not lookup_tid or lookup_tid in queued_ids:
            continue
        if AsyncResult is not None and celery_app is not None:
            try:
                res = AsyncResult(lookup_tid, app=celery_app)
                if res.state == "RETRY":
                    continue
                if res.state == "STARTED":
                    live_ids = _get_active_task_ids()
                    # Skip if inspect could not verify live workers or if a live worker is still running it.
                    if live_ids is None or lookup_tid in live_ids:
                        continue
            except Exception:
                # Skip uncertain result-backend lookups so active workers are never released prematurely
                continue
        released_pairs.append((job.id, tid))

    if not released_pairs:
        return 0

    now_ts = timezone.now()
    updated = 0
    for job_id, old_tid in released_pairs:
        updated += int(
            RestaurantJob.objects.filter(
                id=job_id,
                stage__in=["pending", "queued"],
                celery_task_id=old_tid,
                updated_at__lt=cutoff,
            ).update(
                stage="pending",
                celery_task_id="",
                updated_at=now_ts,
            )
        )
    if updated:
        logger.warning(
            "[FAIR_FEEDER] Released %d orphaned pending job(s) missing from '%s' back to staging.",
            updated,
            root_name,
        )
    return updated


def feed_zomato_queue(
    connection: Optional[Redis] = None,
    broker_connection: Optional[Redis] = None,
    max_global_queued: Optional[int] = None,
    batch_id: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    Bounded Fair-Feeder (<= 40 default, or dashboard-configured limit):
    - 1 active user  -> uses all configured slots.
    - N active users -> divides the configured slots equally (`limit // N` + rotating remainder).
    Dispatches pending PostgreSQL `RestaurantJob` rows (`celery_task_id=''`) into `'zomato'`.
    """
    from scraper_app.models import RestaurantJob
    from scraper_app.tasks import process_restaurant_task

    root_name = FairQueue.get_root_queue_name()
    conn = connection or get_redis_connection()
    broker_conn = broker_connection or get_celery_broker_connection()
    global_cap = int(
        max_global_queued
        if max_global_queued is not None
        else get_configured_max_queue_jobs(connection=conn)
    )

    lock = conn.lock(FAIR_FEEDER_LOCK_KEY, timeout=10, blocking_timeout=2)
    acquired = False
    try:
        acquired = bool(lock.acquire(blocking=True))
        if not acquired:
            return {"status": "busy", "fed_jobs": 0, "fed_for_target_batch": 0, "queue": root_name}

        _release_orphaned_pending_jobs(broker_conn, root_name)

        current_queued = int(broker_conn.llen(root_name))
        global_slots_left = max(0, global_cap - current_queued)
        if global_slots_left == 0:
            return {
                "status": "window_full",
                "fed_jobs": 0,
                "fed_for_target_batch": 0,
                "queued_in_redis": current_queued,
                "queue": root_name,
            }

        owners_raw = list(
            RestaurantJob.objects.filter(
                batch__status="processing_restaurants",
                stage="pending",
                celery_task_id="",
            )
            .values_list("batch__user_id", flat=True)
            .distinct()
        )
        owners = sorted(set(owners_raw), key=lambda x: (x is None, x or 0))
        if not owners:
            return {
                "status": "idle",
                "fed_jobs": 0,
                "fed_for_target_batch": 0,
                "active_users": 0,
                "queue": root_name,
            }

        last_token = _decode_redis_text(conn.get(FAIR_FEEDER_CURSOR_KEY))
        rotated_owners = _rotate_owners(owners, last_token)
        num_owners = len(rotated_owners)

        # Divide all 30 global slots fairly across active users
        base_quota = max(1, global_cap // num_owners)
        extra_slots = global_cap % num_owners if num_owners <= global_cap else 0

        per_owner_picks: List[List[RestaurantJob]] = []
        with transaction.atomic():
            for idx, owner_id in enumerate(rotated_owners):
                owner_q = (
                    models.Q(batch__user_id=owner_id)
                    if owner_id is not None
                    else models.Q(batch__user__isnull=True)
                )
                in_flight = (
                    RestaurantJob.objects.filter(owner_q, batch__status="processing_restaurants")
                    .filter(
                        models.Q(stage__in=["queued", "processing_details", "details_done", "processing_reviews"])
                        | models.Q(stage="pending", celery_task_id__gt="")
                    )
                    .count()
                )
                owner_quota = base_quota + (1 if idx < extra_slots else 0)
                slots_needed = max(0, owner_quota - in_flight)
                if slots_needed <= 0:
                    continue

                jobs_for_owner = list(
                    RestaurantJob.objects.select_for_update(skip_locked=True)
                    .select_related("batch")
                    .filter(
                        owner_q,
                        batch__status="processing_restaurants",
                        stage="pending",
                        celery_task_id="",
                    )
                    .order_by("batch__created_at", "id")[:slots_needed]
                )
                if jobs_for_owner:
                    per_owner_picks.append(jobs_for_owner)

            if not per_owner_picks:
                return {
                    "status": "satisfied",
                    "fed_jobs": 0,
                    "fed_for_target_batch": 0,
                    "active_users": num_owners,
                    "queue": root_name,
                }

            chosen_jobs: List[RestaurantJob] = []
            max_depth = max(len(lst) for lst in per_owner_picks)
            for idx in range(max_depth):
                for lst in per_owner_picks:
                    if idx < len(lst):
                        chosen_jobs.append(lst[idx])
                        if len(chosen_jobs) >= global_slots_left:
                            break
                if len(chosen_jobs) >= global_slots_left:
                    break

            # Persist a durable claim token inside the row-locked transaction before publishing
            claim_now = timezone.now()
            claimed_jobs: List[Tuple[RestaurantJob, str, str]] = []
            for job_record in chosen_jobs:
                task_uuid = str(uuid.uuid4())
                claim_token = f"claiming:{task_uuid}"
                job_record.celery_task_id = claim_token
                job_record.updated_at = claim_now
                claimed_jobs.append((job_record, task_uuid, claim_token))
            if chosen_jobs:
                RestaurantJob.objects.bulk_update(chosen_jobs, ["celery_task_id", "updated_at"], batch_size=500)

        # Publish outside DB transaction rollback risk; promote matching claims or release confirmed non-sent claims
        dispatched_entries: List[Tuple[RestaurantJob, str, str]] = []
        rejected_claims: List[Tuple[int, str]] = []
        now_ts = timezone.now()
        try:
            for idx, (job_record, task_uuid, claim_token) in enumerate(claimed_jobs):
                batch = job_record.batch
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
                        },
                        task_id=task_uuid,
                        queue=root_name,
                    )
                except (ValueError, TypeError, ConnectionRefusedError):
                    # Confirmed pre-send failure + unattempted subsequent claims can be safely cleared
                    for unpub_job, _, unpub_claim in claimed_jobs[idx:]:
                        rejected_claims.append((unpub_job.id, unpub_claim))
                    raise
                except Exception as pub_err:
                    # Unknown outcome for attempted publish: worker may already have reserved it off the ready list,
                    # so retain this claim for stale-claim reconciliation while releasing unattempted subsequent claims.
                    logger.warning(
                        "[FAIR_FEEDER] Uncertain publish outcome for job %d (claim=%s); retaining claim: %s",
                        job_record.id,
                        claim_token,
                        pub_err,
                    )
                    for unpub_job, _, unpub_claim in claimed_jobs[idx + 1 :]:
                        rejected_claims.append((unpub_job.id, unpub_claim))
                    raise
                promoted_id = str(getattr(async_res, "id", None) or task_uuid)
                job_record.stage = "queued"
                job_record.celery_task_id = promoted_id
                job_record.updated_at = now_ts
                dispatched_entries.append((job_record, claim_token, promoted_id))
        finally:
            for job_record, claim_token, promoted_id in dispatched_entries:
                RestaurantJob.objects.filter(
                    id=job_record.id,
                    celery_task_id=claim_token,
                    stage="pending",
                ).update(
                    stage="queued",
                    celery_task_id=promoted_id,
                    updated_at=now_ts,
                )
            for failed_job_id, failed_claim_token in rejected_claims:
                RestaurantJob.objects.filter(
                    id=failed_job_id,
                    celery_task_id=failed_claim_token,
                    stage__in=["pending", "queued"],
                ).update(
                    stage="pending",
                    celery_task_id="",
                    updated_at=now_ts,
                )

        dispatched_jobs: List[RestaurantJob] = [entry[0] for entry in dispatched_entries]

        last_fed_owner = getattr(dispatched_jobs[-1].batch, "user_id", None)
        conn.set(FAIR_FEEDER_CURSOR_KEY, _owner_token(last_fed_owner))

        target_batch_str = str(batch_id) if batch_id else ""
        fed_for_target = (
            sum(1 for j in dispatched_jobs if str(j.batch_id) == target_batch_str)
            if target_batch_str
            else len(dispatched_jobs)
        )
        new_queued_len = int(broker_conn.llen(root_name))
        logger.info(
            "[FAIR_FEEDER] Fed %d Celery task(s) into '%s' across %d user(s) (quota=%d/user, redis_len=%d).",
            len(dispatched_jobs),
            root_name,
            num_owners,
            base_quota,
            new_queued_len,
        )
        return {
            "status": "fed",
            "fed_jobs": len(dispatched_jobs),
            "fed_for_target_batch": fed_for_target,
            "active_users": num_owners,
            "target_window": base_quota,
            "queued_in_redis": new_queued_len,
            "queue": root_name,
        }
    finally:
        if acquired:
            try:
                lock.release()
            except Exception:
                pass


def clear_batch_from_zomato_queue(
    connection: Optional[Redis] = None,
    batch_id: Optional[Any] = None,
    clear_started: bool = True,
    **_: Any,
) -> Dict[str, Any]:
    """
    Removes queued Celery tasks & failed-queue entries belonging to `batch_id`
    and revokes matching task IDs, leaving all other batches untouched.
    """
    target_batch = str(batch_id or "").strip()
    root_name = FairQueue.get_root_queue_name()
    extraction_queue = FairQueue.get_extraction_queue_name()
    failed_queue = FairQueue.get_failed_queue_name()
    if not target_batch:
        return {"queue": root_name, "cleared_jobs": 0, "revoked_tasks": 0}

    broker_conn = connection or get_celery_broker_connection()
    known_task_ids: Set[str] = set()
    try:
        from scraper_app.models import RestaurantJob, ScrapeBatch

        known_task_ids.update(
            RestaurantJob.objects.filter(batch_id=target_batch)
            .exclude(celery_task_id="")
            .values_list("celery_task_id", flat=True)
        )
        batch_obj = ScrapeBatch.objects.filter(requestid=target_batch).first()
        if batch_obj:
            if batch_obj.celery_task_id:
                known_task_ids.add(batch_obj.celery_task_id)
            if batch_obj.extraction_task_id:
                known_task_ids.add(batch_obj.extraction_task_id)
    except Exception:
        pass

    cleared_queued = 0
    task_ids_to_revoke: Set[str] = set(known_task_ids)

    for q_name in (root_name, extraction_queue):
        try:
            for raw_item in broker_conn.lrange(q_name, 0, -1):
                tid, kwargs_dict = _parse_celery_message(raw_item)
                if (tid and tid in known_task_ids) or str(kwargs_dict.get("batch_id") or "").strip() == target_batch:
                    removed = broker_conn.lrem(q_name, 0, raw_item)
                    if removed:
                        cleared_queued += int(removed)
                    if tid:
                        task_ids_to_revoke.add(tid)
        except Exception as err:
            logger.debug("[FAIR_FEEDER] Error scanning broker queue '%s': %s", q_name, err)

    try:
        for raw_item in broker_conn.lrange(failed_queue, 0, -1):
            payload = json.loads(_decode_redis_text(raw_item))
            if str(payload.get("batch_id") or "").strip() == target_batch:
                broker_conn.lrem(failed_queue, 0, raw_item)
    except Exception:
        pass

    revoked_count = 0
    if task_ids_to_revoke:
        try:
            from zomato_scraper.celery import app as celery_app

            celery_app.control.revoke(list(task_ids_to_revoke), terminate=bool(clear_started))
            revoked_count = len(task_ids_to_revoke)
        except Exception as rev_err:
            logger.debug("[FAIR_FEEDER] Non-fatal revoke notice for batch %s: %s", target_batch, rev_err)

    logger.info(
        "[FAIR_FEEDER] Cleared batch %s from Celery queues (queued_removed=%d, revoked=%d).",
        target_batch,
        cleared_queued,
        revoked_count,
    )
    return {
        "queue": root_name,
        "batch_id": target_batch,
        "cleared_jobs": cleared_queued,
        "revoked_tasks": revoked_count,
    }


class FairQueueOverviewAPIView(APIView):
    """Exposes live Celery Redis queue depths and user-scoped PostgreSQL backlog."""

    permission_classes = [permissions.IsAuthenticated]

    def get(self, request) -> Response:
        from scraper_app.models import RestaurantJob
        from zomato_scraper.celery import app as celery_app

        root_name = FairQueue.get_root_queue_name()
        extraction_queue = FairQueue.get_extraction_queue_name()
        scheduler_queue = FairQueue.get_scheduler_queue_name()
        failed_queue = FairQueue.get_failed_queue_name()
        broker_conn = get_celery_broker_connection()
        staff = is_staff_or_superuser(request.user)

        job_scope = RestaurantJob.objects.filter(batch__status="processing_restaurants")
        if not staff:
            job_scope = job_scope.filter(batch__user=request.user)

        pending_backlog = job_scope.filter(stage="pending", celery_task_id="").count()
        in_flight_jobs = job_scope.filter(
            models.Q(stage__in=["queued", "processing_details", "details_done", "processing_reviews"])
            | models.Q(stage="pending", celery_task_id__gt="")
        ).count()
        failed_jobs_count = (
            RestaurantJob.objects.filter(stage__in=["details_failed", "reviews_failed", "failed_all_retries"])
            if staff
            else RestaurantJob.objects.filter(
                batch__user=request.user,
                stage__in=["details_failed", "reviews_failed", "failed_all_retries"],
            )
        ).count()

        active_count = 0
        reserved_count = 0
        try:
            insp = celery_app.control.inspect(timeout=0.5)
            active_count = sum(len(v) for v in (insp.active() or {}).values() if isinstance(v, list))
            reserved_count = sum(len(v) for v in (insp.reserved() or {}).values() if isinstance(v, list))
        except Exception:
            pass

        queues_payload = []
        for q_name in (root_name, extraction_queue, scheduler_queue, failed_queue):
            try:
                q_len = int(broker_conn.llen(q_name))
            except Exception:
                q_len = 0
            queues_payload.append(
                {
                    "name": q_name,
                    "redis_key": q_name,
                    "queued_jobs": q_len,
                    "active_tasks": active_count if q_name == root_name else 0,
                    "reserved_tasks": reserved_count if q_name == root_name else 0,
                    "failed_jobs": failed_jobs_count if q_name in (root_name, failed_queue) else 0,
                    "user_pending_backlog": pending_backlog if q_name == root_name else 0,
                    "user_in_flight": in_flight_jobs if q_name == root_name else 0,
                }
            )

        return Response(
            {
                "status": "success",
                "broker": "redis",
                "worker_engine": "celery",
                "queues": queues_payload,
            }
        )


def _build_queue_config_payload(user: Any) -> Dict[str, Any]:
    """Builds current fair-queue configuration and live PostgreSQL/Redis telemetry for the dashboard."""
    from scraper_app.models import RestaurantJob, ScrapeBatch
    from scraper_app.views.worker_manager_views import inspect_celery_workers

    conn = get_redis_connection()
    broker_conn = get_celery_broker_connection()
    root_name = FairQueue.get_root_queue_name()
    failed_queue = FairQueue.get_failed_queue_name()
    default_cap = int(getattr(settings, "ZOMATO_FAIR_MAX_GLOBAL_QUEUED", DEFAULT_FAIR_MAX_GLOBAL_QUEUED))
    current_limit = get_configured_max_queue_jobs(connection=conn)

    active_batches_qs = ScrapeBatch.objects.filter(
        status__in=["processing_restaurants", "fetching_details"]
    )
    active_users_count = active_batches_qs.values("user_id").distinct().count()
    active_batches_count = active_batches_qs.count()

    pending_global = RestaurantJob.objects.filter(
        batch__status="processing_restaurants",
        stage="pending",
        celery_task_id="",
    ).count()
    pending_user = RestaurantJob.objects.filter(
        batch__user=user,
        batch__status="processing_restaurants",
        stage="pending",
        celery_task_id="",
    ).count()
    failed_db_count = (
        RestaurantJob.objects.filter(stage__in=["details_failed", "reviews_failed", "failed"])
        .exclude(batch__status="terminated")
        .count()
    )

    try:
        queued_in_redis = int(broker_conn.llen(root_name))
    except Exception:
        queued_in_redis = 0
    try:
        failed_in_redis = int(broker_conn.llen(failed_queue))
    except Exception:
        failed_in_redis = 0

    workers_list, active_tasks, reserved_tasks = inspect_celery_workers()
    beat_sched = getattr(settings, "CELERY_BEAT_SCHEDULE", {}) or {}
    feeder_interval = float(
        (beat_sched.get("fair-feeder-every-1-minute") or {}).get(
            "schedule", getattr(settings, "CELERY_FAIR_FEEDER_INTERVAL", 60.0)
        )
    )
    recovery_interval = float(
        (beat_sched.get("recover-failed-jobs-every-5-minutes") or {}).get(
            "schedule", getattr(settings, "CELERY_FAILED_RECOVERY_INTERVAL", 300.0)
        )
    )

    return {
        "status": "success",
        "queue": root_name,
        "failed_queue": failed_queue,
        "max_queue_jobs": current_limit,
        "default_max_queue_jobs": default_cap,
        "min_queue_jobs": MIN_MANUAL_QUEUE_JOBS,
        "max_allowed_queue_jobs": MAX_MANUAL_QUEUE_JOBS,
        "queued_in_redis": queued_in_redis,
        "failed_in_redis": failed_in_redis,
        "pending_in_db": pending_global,
        "user_pending_in_db": pending_user,
        "failed_in_db": failed_db_count,
        "active_users": active_users_count,
        "active_batches": active_batches_count,
        "workers_online": len(workers_list),
        "active_worker_tasks": active_tasks,
        "reserved_worker_tasks": reserved_tasks,
        "beat_feeder_interval_seconds": feeder_interval,
        "beat_recovery_interval_seconds": recovery_interval,
    }


class QueueConfigAPIView(APIView):
    """
    Dashboard control endpoint (`GET` / `POST /api/queues/config/`):
    - `GET`: returns current queue limit (`<= 40` default or override) and Redis/DB job counts.
    - `POST`: sets manual `max_queue_jobs` (1..500 or reset) and optionally triggers an immediate
      fair-queue push (`push_now=true`) or failed-jobs recovery (`recover_failed_now=true`).
    """

    permission_classes = [IsSuperUser]

    def get(self, request) -> Response:
        return Response(_build_queue_config_payload(request.user))

    def post(self, request) -> Response:
        from rest_framework import status as http_status

        body = request.data if isinstance(request.data, dict) else {}
        conn = get_redis_connection()

        if body.get("reset"):
            updated_limit = set_configured_max_queue_jobs(None, connection=conn)
        elif "max_queue_jobs" in body and body.get("max_queue_jobs") is not None and str(body.get("max_queue_jobs")).strip() != "":
            try:
                requested = int(body["max_queue_jobs"])
            except (TypeError, ValueError):
                return Response(
                    {"status": "error", "message": "max_queue_jobs must be an integer between 1 and 500."},
                    status=http_status.HTTP_400_BAD_REQUEST,
                )
            if requested < MIN_MANUAL_QUEUE_JOBS or requested > MAX_MANUAL_QUEUE_JOBS:
                return Response(
                    {"status": "error", "message": f"max_queue_jobs must be between {MIN_MANUAL_QUEUE_JOBS} and {MAX_MANUAL_QUEUE_JOBS}."},
                    status=http_status.HTTP_400_BAD_REQUEST,
                )
            updated_limit = set_configured_max_queue_jobs(requested, connection=conn)
        else:
            updated_limit = get_configured_max_queue_jobs(connection=conn)

        feed_result = None
        if bool(body.get("push_now")):
            feed_result = feed_zomato_queue(connection=conn, max_global_queued=updated_limit)

        recovery_result = None
        if bool(body.get("recover_failed_now")):
            from scraper_app.views.failed_jobs_views import FailedJobsHandler

            recovery_result = FailedJobsHandler().process_failed_jobs()

        payload = _build_queue_config_payload(request.user)
        payload["feed_result"] = feed_result
        payload["recovery_result"] = recovery_result
        return Response(payload)


fair_queue_overview_api = FairQueueOverviewAPIView.as_view()
queue_config_api = QueueConfigAPIView.as_view()
