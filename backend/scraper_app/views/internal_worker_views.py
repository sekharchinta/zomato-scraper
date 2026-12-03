"""
views/internal_worker_views.py
Internal HTTP execution endpoints invoked by the pure-Celery `worker/` nodes.
All scraping, parsing, queue feeding, retry tracking, and DB updates happen here in backend/.
"""

import hmac
from typing import Any, Dict

from django.conf import settings
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.tasks import (
    MAX_JOB_RETRIES,
    run_extract_urls_logic,
    run_fair_feeder_logic,
    run_process_restaurant_logic,
    run_recover_failed_logic,
)


class IsInternalWorker(permissions.BasePermission):
    """Authenticates requests from standalone `worker/` using shared X-Worker-Secret."""

    def has_permission(self, request, view) -> bool:
        expected = str(getattr(settings, "WORKER_INTERNAL_SECRET", "") or "")
        provided = str(request.headers.get("X-Worker-Secret") or "")
        if not expected or not provided:
            return False
        return hmac.compare_digest(expected, provided)


class _BaseInternalWorkerView(APIView):
    authentication_classes = []
    permission_classes = [IsInternalWorker]

    @staticmethod
    def _payload(request) -> Dict[str, Any]:
        return request.data if isinstance(request.data, dict) else {}


class InternalExtractUrlsView(_BaseInternalWorkerView):
    """Executes `extract_urls_task` inside backend when dispatched by extraction worker."""

    def post(self, request) -> Response:
        data = self._payload(request)
        try:
            res = run_extract_urls_logic(
                batch_id=str(data.get("batch_id") or ""),
                city=str(data.get("city") or ""),
                locations_list=data.get("locations_list"),
                location_raw=data.get("location_raw"),
                location_title=data.get("location_title"),
                max_pages=data.get("max_pages"),
                explicit_user_id=data.get("explicit_user_id"),
                push_to_queue=bool(data.get("push_to_queue", False)),
                task_id=str(data.get("task_id") or ""),
                current_retry=int(data.get("retries", 0) or 0),
                max_retries=int(data.get("max_retries", MAX_JOB_RETRIES) or MAX_JOB_RETRIES),
            )
            if res.get("status") == "retry":
                return Response(res, status=status.HTTP_503_SERVICE_UNAVAILABLE)
            return Response(res, status=status.HTTP_200_OK)
        except Exception as exc:
            return Response({"status": "failed", "retry": False, "error": str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class InternalProcessRestaurantView(_BaseInternalWorkerView):
    """Executes `process_restaurant_task` inside backend when dispatched by zomato worker."""

    def post(self, request) -> Response:
        data = self._payload(request)
        try:
            res = run_process_restaurant_logic(
                batch_id=str(data.get("batch_id") or ""),
                job_record_id=data.get("job_record_id"),
                restaurant_url=str(data.get("restaurant_url") or ""),
                name=str(data.get("name") or ""),
                city=str(data.get("city") or ""),
                location=str(data.get("location") or ""),
                max_review_pages=data.get("max_review_pages", 10),
                resume_stage=data.get("resume_stage"),
                task_id=str(data.get("task_id") or ""),
                current_retry=int(data.get("retries", 0) or 0),
                max_retries=int(data.get("max_retries", MAX_JOB_RETRIES) or MAX_JOB_RETRIES),
            )
            if res.get("status") == "retry":
                return Response(res, status=status.HTTP_503_SERVICE_UNAVAILABLE)
            return Response(res, status=status.HTTP_200_OK)
        except Exception as exc:
            return Response({"status": "failed", "retry": False, "error": str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class InternalFairFeederView(_BaseInternalWorkerView):
    """Executes `run_fair_feeder` inside backend when dispatched by scheduler worker."""

    def post(self, request) -> Response:
        data = self._payload(request)
        res = run_fair_feeder_logic(jobs_limit=data.get("jobs_limit"))
        return Response(res, status=status.HTTP_200_OK)


class InternalRecoverFailedView(_BaseInternalWorkerView):
    """Executes `recover_failed_restaurant_jobs` inside backend when dispatched by scheduler worker."""

    def post(self, request) -> Response:
        data = self._payload(request)
        res = run_recover_failed_logic(jobs_limit=data.get("jobs_limit"))
        return Response(res, status=status.HTTP_200_OK)
