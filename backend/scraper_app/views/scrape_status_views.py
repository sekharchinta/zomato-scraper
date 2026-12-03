"""
views/scrape_status_views.py
Step 7 of Pipeline: Verifies worker completion statuses, updates final batch progress
in PostgreSQL, triggers completion alerts, and exposes fine-grained RestaurantJob statuses.
"""

from django.db import models
from django.utils import timezone as dj_timezone
from rest_framework import generics, permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.drf.permissions import IsBatchOwnerOrStaff, is_staff_or_superuser
from scraper_app.models import RestaurantJob, RestaurantRecord, ScrapeBatch
from scraper_app.serializers.batch_serializers import (
    CompletedBatchSerializer,
    RestaurantJobSerializer,
    ScrapeBatchSummarySerializer,
)
from scraper_app.views.base_views import BatchLookupMixin
from scraper_app.views.producer_views import start_queued_batch


class ScrapeStatusAPIView(BatchLookupMixin, APIView):
    """
    DRF APIView for live batch telemetry and completion verification.
    Supports special 'active' lookup or specific batch UUID/request_id.
    Strictly scoped to authenticated user (or staff).
    """

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def _build_running_and_queued(self, user_q: models.Q, exclude_batch_id: str = ""):
        running_batch = (
            ScrapeBatch.objects.filter(
                models.Q(status__in=["processing_restaurants", "fetching_details"]) & user_q
            )
            .order_by("-updated_at")
            .first()
        )
        running_info = ScrapeBatchSummarySerializer(running_batch).data if running_batch else None

        queued_qs = ScrapeBatch.objects.filter(
            models.Q(status__in=["queued", "pending"]) & user_q
        ).order_by("created_at")
        queued_batches = [
            {
                "batch_id": str(b.batch_id),
                "request_id": b.request_id,
                "city": b.city,
                "location": b.location,
                "status": b.status,
                "created_at": dj_timezone.localtime(b.created_at).isoformat(),
                "time_str": dj_timezone.localtime(b.created_at).strftime("%H:%M:%S"),
            }
            for b in queued_qs
            if str(b.batch_id) != exclude_batch_id
        ]
        return running_info, queued_batches

    def get(self, request, request_id: str) -> Response:
        user = request.user
        user_q = self.get_user_scope_q(user)
        req = None

        if request_id == "active":
            req = (
                ScrapeBatch.objects.filter(
                    models.Q(status__in=["processing_restaurants", "fetching_details"]) & user_q
                )
                .order_by("-updated_at")
                .first()
            )
            if not req:
                queued = (
                    ScrapeBatch.objects.filter(models.Q(status__in=["queued", "pending"]) & user_q)
                    .order_by("created_at")
                    .first()
                )
                if queued:
                    start_queued_batch(queued)
                    queued.refresh_from_db()
                    req = queued
            if not req:
                req = ScrapeBatch.objects.filter(user_q).order_by("-updated_at").first()
            if not req:
                return Response({"status": "error", "message": "No active batches found"}, status=status.HTTP_404_NOT_FOUND)
        else:
            req = self.resolve_batch(request_id)
            if not req:
                running_info, queued_batches = self._build_running_and_queued(user_q)
                return Response(
                    {
                        "status": "not_found",
                        "message": f"Request ID '{request_id}' not found in PostgreSQL.",
                        "active_running_batch": running_info,
                        "queued_batches": queued_batches,
                    },
                    status=status.HTTP_404_NOT_FOUND,
                )
            self.check_object_permissions(request, req)

        if req.status in ["queued", "pending"]:
            start_queued_batch(req)
            req.refresh_from_db()

        # Verify worker completion counts and finalize ScrapeBatch if all jobs settled
        if (
            req.status not in ["completed", "terminated", "failed"]
            and not str(req.extraction_task_id or "").strip()
            and req.total_restaurants > 0
            and (req.completed_jobs + req.failed_jobs) >= req.total_restaurants
        ):
            req.status = "completed"
            req.progress = 100
            if not req.completed_at:
                req.completed_at = dj_timezone.now()
            req.save(update_fields=["status", "progress", "completed_at", "updated_at"])
            try:
                from scraper_app.views.fair_queue_views import clear_batch_from_zomato_queue, feed_zomato_queue

                clear_batch_from_zomato_queue(
                    batch_id=req.requestid,
                    clear_finished=True,
                    clear_failed=True,
                    clear_started=False,
                )
                feed_zomato_queue()
            except Exception:
                pass

        running_info, queued_batches = self._build_running_and_queued(user_q, exclude_batch_id=str(req.batch_id))

        recent_completed_qs = (
            ScrapeBatch.objects.filter(
                (
                    models.Q(status="completed")
                    | models.Q(status__in=["terminated", "failed"], total_restaurants__gt=0)
                    | models.Q(progress=100, total_restaurants__gt=0)
                )
                & user_q
            )
            .exclude(models.Q(status__in=["terminated", "failed"], total_restaurants=0))
            .order_by(
                models.F("completed_at").desc(nulls_last=True),
                models.F("updated_at").desc(),
                models.F("created_at").desc(),
            )[:25]
        )
        completed_batches_data = CompletedBatchSerializer(recent_completed_qs, many=True).data

        if req.status == "completed":
            try:
                from scraper_app.alerts import check_and_alert_batch_status
                check_and_alert_batch_status(req)
            except Exception:
                pass

        return Response(
            {
                "status": "success",
                "request_id": req.request_id,
                "batch_id": str(req.batch_id),
                "city": req.city,
                "location": req.location,
                "latitude": float(req.latitude) if getattr(req, "latitude", None) else None,
                "longitude": float(req.longitude) if getattr(req, "longitude", None) else None,
                "task_status": req.status,
                "progress": req.progress,
                "total_restaurants": req.total_restaurants,
                "completed_jobs": req.completed_jobs,
                "failed_jobs": req.failed_jobs,
                "scraped_details": req.scraped_details,
                "scraped_reviews": req.scraped_reviews,
                "parsed_delivery": req.scraped_details,
                "is_cached": False,
                "fields_selected": req.fields_selected,
                "error_message": req.error_message,
                "created_at": dj_timezone.localtime(req.created_at).isoformat(),
                "updated_at": dj_timezone.localtime(req.updated_at).isoformat(),
                "queued_batches": queued_batches,
                "completed_batches": completed_batches_data,
                "active_running_batch": running_info,
            }
        )


class BatchJobsListAPIView(BatchLookupMixin, generics.ListAPIView):
    """
    DRF ListAPIView exposing fine-grained per-restaurant RestaurantJob statuses
    ('pending', 'processing_details', 'details_done', 'processing_reviews', 'completed', etc.)
    for any authorized batch.
    """

    serializer_class = RestaurantJobSerializer
    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def get_queryset(self):
        batch = self.get_authorized_batch(self.request, self.kwargs["request_id"])
        self._batch = batch
        qs = RestaurantJob.objects.filter(batch=batch).order_by("id")
        stage = str(self.request.query_params.get("stage") or "").strip()
        if stage:
            qs = qs.filter(stage=stage)
        return qs

    def list(self, request, *args, **kwargs) -> Response:
        queryset = self.get_queryset()
        serializer = self.get_serializer(queryset, many=True)
        stage_breakdown = {
            row["stage"]: row["count"]
            for row in RestaurantJob.objects.filter(batch=self._batch)
            .values("stage")
            .annotate(count=models.Count("id"))
        }
        return Response(
            {
                "status": "success",
                "batch_id": str(self._batch.batch_id),
                "batch_status": self._batch.status,
                "total_jobs": len(serializer.data),
                "stage_breakdown": stage_breakdown,
                "jobs": serializer.data,
            }
        )


scrape_status_api = ScrapeStatusAPIView.as_view()
batch_jobs_list_api = BatchJobsListAPIView.as_view()
