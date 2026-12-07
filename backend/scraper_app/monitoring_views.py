"""Internal JSON metrics for RedisTimeSeries collection (aggregate-only, no PII/high-cardinality labels)."""

import hmac

from django.conf import settings
from django.db import connection
from django.db.models import Count, Sum
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_GET

from .models import RestaurantJob, RestaurantRecord, ScrapeBatch

ACTIVE_BATCH_STATUSES = ("queued", "in_progress", "processing_restaurants")


def _collect_postgres_metrics() -> dict:
    """Return aggregate PostgreSQL connection and database size metrics."""
    metrics = {
        "connections_total": 0,
        "connections_active": 0,
        "db_size_bytes": 0,
    }
    if connection.vendor != "postgresql":
        return metrics

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    COUNT(*)::bigint AS total_conns,
                    COUNT(*) FILTER (WHERE state = 'active')::bigint AS active_conns,
                    pg_database_size(current_database())::bigint AS db_size_bytes
                FROM pg_stat_activity
                WHERE datname = current_database()
                """
            )
            row = cursor.fetchone()
            if row:
                metrics["connections_total"] = int(row[0] or 0)
                metrics["connections_active"] = int(row[1] or 0)
                metrics["db_size_bytes"] = int(row[2] or 0)
    except Exception:
        pass
    return metrics


@require_GET
def redis_timeseries_metrics(request):
    """Return aggregate batch, job, collection, and database counts for the RedisTimeSeries collector."""
    expected_secret = getattr(settings, "WORKER_INTERNAL_SECRET", "") or ""
    supplied_secret = request.headers.get("X-Internal-Metrics-Secret", "") or ""

    if not expected_secret or not hmac.compare_digest(supplied_secret, expected_secret):
        return JsonResponse({"error": "Unauthorized"}, status=401)

    job_rows = RestaurantJob.objects.values("stage").annotate(total=Count("id"))
    raw_job_counts = {row["stage"]: int(row["total"]) for row in job_rows}
    jobs_by_stage = {
        stage: raw_job_counts.get(stage, 0)
        for stage, _label in RestaurantJob.STAGE_CHOICES
    }

    pushed_rows = (
        RestaurantJob.objects.filter(celery_task_id__gt="")
        .values("stage")
        .annotate(total=Count("id"))
    )
    pushed_counts = {row["stage"]: int(row["total"]) for row in pushed_rows}
    pushed_queued = sum(
        pushed_counts.get(stage, 0)
        for stage in ("pending", "queued", "processing_details", "details_done", "processing_reviews")
    )
    pushed_completed = pushed_counts.get("completed", 0)
    pushed_failed = sum(
        pushed_counts.get(stage, 0)
        for stage in ("details_failed", "reviews_failed", "failed_all_retries")
    )

    batch_rows = ScrapeBatch.objects.values("status").annotate(total=Count("requestid"))
    raw_batch_counts = {row["status"]: int(row["total"]) for row in batch_rows}
    batches_by_status = {
        status: raw_batch_counts.get(status, 0)
        for status, _label in ScrapeBatch.STATUS_CHOICES
    }

    batch_agg = ScrapeBatch.objects.aggregate(
        total_restaurants=Sum("total_restaurants"),
        scraped_details=Sum("scraped_details"),
        scraped_reviews=Sum("scraped_reviews"),
    )
    job_retries = RestaurantJob.objects.aggregate(total=Sum("retries_count"))["total"] or 0

    oldest_active = (
        ScrapeBatch.objects.filter(status__in=ACTIVE_BATCH_STATUSES)
        .order_by("updated_at")
        .values_list("updated_at", flat=True)
        .first()
    )
    oldest_active_age_seconds = (
        max(0.0, (timezone.now() - oldest_active).total_seconds())
        if oldest_active is not None
        else 0.0
    )

    return JsonResponse(
        {
            "queued": pushed_queued,
            "completed": pushed_completed,
            "failed": pushed_failed,
            "batches_by_status": batches_by_status,
            "jobs_by_stage": jobs_by_stage,
            "totals": {
                "batches": sum(batches_by_status.values()),
                "restaurants_discovered": int(batch_agg["total_restaurants"] or 0),
                "restaurants_stored": int(RestaurantRecord.objects.count()),
                "details_scraped": int(batch_agg["scraped_details"] or 0),
                "reviews_scraped": int(batch_agg["scraped_reviews"] or 0),
                "job_retries": int(job_retries),
                "oldest_active_batch_age_seconds": round(oldest_active_age_seconds, 2),
            },
            "postgres": _collect_postgres_metrics(),
        }
    )
