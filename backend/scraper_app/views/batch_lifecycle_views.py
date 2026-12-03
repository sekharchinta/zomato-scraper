"""
views/batch_lifecycle_views.py
Batch History Listing, Termination, and Cancellation/Deletion DRF Views.
"""

import logging
from django.db import models, transaction
from django.utils import timezone
from rest_framework import generics, permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.drf.permissions import IsBatchOwnerOrStaff
from scraper_app.models import RestaurantJob, RestaurantRecord, ScrapeBatch
from scraper_app.serializers.batch_serializers import CompletedBatchSerializer
from scraper_app.views.base_views import BatchLookupMixin
from scraper_app.views.producer_views import advance_next_queued_batch, complete_or_terminate_batch_and_advance

logger = logging.getLogger("batch_lifecycle_views")


class CompletedBatchesAPIView(BatchLookupMixin, generics.ListAPIView):
    """
    DRF ListAPIView returning user-scoped completed/terminated ScrapeBatch history.
    """

    serializer_class = CompletedBatchSerializer
    permission_classes = [permissions.IsAuthenticated]

    def get_queryset(self):
        limit = int(self.request.query_params.get("limit", 25))
        user_filter = self.get_user_scope_q(self.request.user)
        return (
            ScrapeBatch.objects.filter(
                (
                    models.Q(status="completed")
                    | models.Q(status__in=["terminated", "failed"], total_restaurants__gt=0)
                    | models.Q(progress=100, total_restaurants__gt=0)
                )
                & user_filter
            )
            .exclude(models.Q(status__in=["terminated", "failed"], total_restaurants=0))
            .order_by(
                models.F("completed_at").desc(nulls_last=True),
                models.F("updated_at").desc(),
                models.F("created_at").desc(),
            )[:limit]
        )

    def list(self, request, *args, **kwargs) -> Response:
        queryset = self.get_queryset()
        data = self.get_serializer(queryset, many=True).data
        return Response({"status": "success", "total": len(data), "batches": data})


class TerminateBatchAPIView(BatchLookupMixin, APIView):
    """
    Terminates an active/queued batch, revokes pending Celery tasks, retains partial
    extracted RestaurantRecord entries, and advances the user's next queued batch.
    """

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def post(self, request, request_id: str) -> Response:
        req = self.get_authorized_batch(request, request_id)
        batch_id_str = str(req.batch_id)
        city = req.city
        location = req.location

        now_ts = timezone.now()
        updated = (
            ScrapeBatch.objects.filter(pk=req.pk)
            .exclude(status__in=["terminated", "completed"])
            .update(
                status="terminated",
                extraction_task_id="",
                completed_at=req.completed_at or now_ts,
                error_message="Process terminated by user.",
                updated_at=now_ts,
            )
        )
        req.refresh_from_db()
        if updated == 0:
            if req.status == "completed":
                return Response(
                    {
                        "status": "error",
                        "message": f"Batch {batch_id_str} is already completed and cannot be terminated.",
                        "batch_id": batch_id_str,
                        "batch_status": req.status,
                        "city": city,
                        "location": location,
                    },
                    status=status.HTTP_409_CONFLICT,
                )
            # Idempotent retry recovery if an earlier termination crashed before marking jobs
            if RestaurantJob.objects.filter(batch=req).exclude(stage__in=["completed", "terminated"]).exists():
                RestaurantJob.objects.filter(batch=req).exclude(stage="completed").update(stage="terminated")
                try:
                    from scraper_app.views.fair_queue_views import clear_batch_from_zomato_queue, feed_zomato_queue

                    clear_batch_from_zomato_queue(
                        batch_id=batch_id_str,
                        clear_finished=True,
                        clear_failed=True,
                        clear_started=True,
                    )
                    feed_zomato_queue()
                except Exception as q_err:
                    logger.warning("Error cancelling queue jobs on terminate retry for batch %s: %s", batch_id_str, q_err)
            return Response(
                {
                    "status": "success",
                    "message": f"Batch {batch_id_str} is already {req.status}.",
                    "batch_id": batch_id_str,
                    "batch_status": req.status,
                    "city": city,
                    "location": location,
                    "next_batch": None,
                }
            )

        RestaurantJob.objects.filter(batch=req).exclude(stage="completed").update(stage="terminated")

        try:
            from scraper_app.views.fair_queue_views import clear_batch_from_zomato_queue, feed_zomato_queue

            clear_batch_from_zomato_queue(
                batch_id=batch_id_str,
                clear_finished=True,
                clear_failed=True,
                clear_started=True,
            )
            feed_zomato_queue()
        except Exception as q_err:
            logger.warning("Error cancelling queue jobs on terminate for batch %s: %s", batch_id_str, q_err)

        try:
            next_batch = advance_next_queued_batch(req)
        except Exception as adv_err:
            logger.warning("Error advancing next queued batch after terminate for %s: %s", batch_id_str, adv_err)
            next_batch = None

        next_batch_info = None
        if next_batch and next_batch.requestid != req.requestid:
            next_batch_info = {
                "batch_id": str(next_batch.batch_id),
                "request_id": next_batch.request_id,
                "city": next_batch.city,
                "location": next_batch.location,
                "status": next_batch.status,
            }

        return Response(
            {
                "status": "success",
                "message": f"Successfully terminated scrape process for {city} ({location}). Partial data retained in database.",
                "batch_id": batch_id_str,
                "batch_status": "terminated",
                "city": city,
                "location": location,
                "next_batch": next_batch_info,
            }
        )


class DeleteBatchAPIView(BatchLookupMixin, generics.DestroyAPIView):
    """
    DRF DestroyAPIView (with POST alias for legacy frontend clients) that revokes
    Celery tasks in Redis and deletes DB jobs, records, and batch.
    """

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def _delete_batch_resources(self, request, request_id: str) -> Response:
        req = self.get_authorized_batch(request, request_id)
        batch_id_str = str(req.batch_id)
        city = req.city
        location = req.location
        cancelled_jobs = 0

        try:
            from scraper_app.views.fair_queue_views import clear_batch_from_zomato_queue, feed_zomato_queue

            clr_res = clear_batch_from_zomato_queue(
                batch_id=batch_id_str,
                clear_finished=True,
                clear_failed=True,
                clear_started=True,
            )
            cancelled_jobs = clr_res.get("cleared_jobs", 0)
            feed_zomato_queue()
        except Exception as redis_err:
            logger.error("Error clearing Redis jobs for batch %s: %s", batch_id_str, redis_err)

        with transaction.atomic():
            req.jobs.all().delete()
            RestaurantRecord.objects.filter(batch=req).delete()
            req.delete()

        logger.info(
            "Successfully cancelled and deleted batch %s (%s, %s) from Redis and PostgreSQL (%d jobs removed).",
            batch_id_str,
            city,
            location,
            cancelled_jobs,
        )

        return Response(
            {
                "status": "success",
                "message": f"Successfully deleted queued request for {city} ({location}) from Redis queue ({cancelled_jobs} job(s) removed) and database.",
                "batch_id": batch_id_str,
                "city": city,
                "location": location,
            }
        )

    def delete(self, request, request_id: str, *args, **kwargs) -> Response:
        return self._delete_batch_resources(request, request_id)

    def post(self, request, request_id: str, *args, **kwargs) -> Response:
        return self._delete_batch_resources(request, request_id)


get_completed_batches_api = CompletedBatchesAPIView.as_view()
terminate_batch_api = TerminateBatchAPIView.as_view()
delete_batch_api = DeleteBatchAPIView.as_view()
