"""
URL Configuration for Zomato-Scraper.
Wires modular DRF *_views.py modules while keeping all existing SPA & /api/... contracts intact.
"""

from django.conf import settings
from django.contrib import admin
from django.urls import include, path, re_path
from django.views.static import serve

from scraper_app.views.alerts_views import TestSlackAlertAPIView
from scraper_app.views.auth_views import (
    CurrentUserAPIView,
    GoogleAuthConfigAPIView,
    GoogleAuthLoginAPIView,
    LogoutAPIView,
)
from scraper_app.views.batch_lifecycle_views import (
    CompletedBatchesAPIView,
    DeleteBatchAPIView,
    TerminateBatchAPIView,
)
from scraper_app.views.csrf_views import CsrfTokenAPIView
from scraper_app.views.export_views import ExportCsvAPIView
from scraper_app.views.failed_jobs_views import (
    FailedJobsRequeueAPIView,
    FailedJobsStatusAPIView,
)
from scraper_app.views.fair_queue_views import FairQueueOverviewAPIView, QueueConfigAPIView
from scraper_app.views.fetch_location_views import FetchLocationsAPIView
from scraper_app.views.frontend_views import react_app_view
from scraper_app.views.internal_worker_views import (
    InternalExtractUrlsView,
    InternalFairFeederView,
    InternalProcessRestaurantView,
    InternalRecoverFailedView,
)
from scraper_app.views.parser_views import ReparseBatchDataAPIView
from scraper_app.views.producer_views import (
    ProducerPushQueueAPIView,
    StartQueuedBatchAPIView,
)
from scraper_app.views.restaurant_views import RestaurantTaskExecuteAPIView
from scraper_app.views.review_views import ReviewTaskExecuteAPIView
from scraper_app.views.schema_views import SchemaFieldsAPIView
from scraper_app.views.scrape_data_views import ScrapeDataAPIView
from scraper_app.views.scrape_status_views import (
    BatchJobsListAPIView,
    ScrapeStatusAPIView,
)
from scraper_app.views.search_locations_views import SearchLocationsAPIView
from scraper_app.views.stats_views import CollectionStatsAPIView
from scraper_app.views.url_extraction_views import (
    ExtractUrlsAPIView,
    StartScrapeAPIView,
)
from scraper_app.views.worker_manager_views import (
    WorkerManagerAssignAPIView,
    WorkerManagerStatusAPIView,
)
from scraper_app.monitoring_views import redis_timeseries_metrics

# Customize Admin Site Branding
admin.site.site_header = "Zomato-Scraper Admin Dashboard"
admin.site.site_title = "Zomato-Scraper Admin"
admin.site.index_title = "Zomato Scraping & Queue Management"

urlpatterns = [
    # Internal monitoring endpoint (aggregate metrics only; no user/batch identifiers)
    # Internal JSON endpoint consumed by the RedisTimeSeries collector.
    path(
        "internal/metrics/redis-timeseries/",
        redis_timeseries_metrics,
        name="redis_timeseries_metrics",
    ),

    # Main React Single Page Application (SPA)
    path("", react_app_view, name="react_app"),

    # CSRF & Google OAuth 2.0 Authentication
    path("api/csrf/", CsrfTokenAPIView.as_view(), name="api_csrf"),
    path("api/auth/google/config/", GoogleAuthConfigAPIView.as_view(), name="api_google_auth_config"),
    path("api/auth/google/", GoogleAuthLoginAPIView.as_view(), name="api_google_auth_callback"),
    path("api/auth/me/", CurrentUserAPIView.as_view(), name="api_auth_me"),
    path("api/auth/logout/", LogoutAPIView.as_view(), name="api_auth_logout"),

    # Step 1 & 2: Location Search (scrape & store) + Fetch Stored Locations (for frontend)
    path("api/search-locations/", SearchLocationsAPIView.as_view(), name="api_search_locations"),
    path("api/locations/", FetchLocationsAPIView.as_view(), name="api_fetch_locations"),
    path("api/locations/<str:request_id>/", FetchLocationsAPIView.as_view(), name="api_fetch_locations_by_request"),

    # Step 3: URL Extraction -> Store Pending Jobs in PostgreSQL 'zomato_jobs'
    path("api/start-scrape/", StartScrapeAPIView.as_view(), name="api_start_scrape"),
    path("api/extract-urls/", ExtractUrlsAPIView.as_view(), name="api_extract_urls"),

    # Step 4: Producer -> Push Pending DB Jobs into User Redis Queues
    path("api/producer/push-queue/<str:request_id>/", ProducerPushQueueAPIView.as_view(), name="api_producer_push_queue"),
    path("api/start-queued-batch/<str:request_id>/", StartQueuedBatchAPIView.as_view(), name="api_start_queued_batch"),

    # Step 5: Worker Manager, Queue Engine, BaseTask Execution & Parsing
    path("api/worker-manager/status/", WorkerManagerStatusAPIView.as_view(), name="api_worker_manager_status"),
    path("api/worker-manager/assign/", WorkerManagerAssignAPIView.as_view(), name="api_worker_manager_assign"),
    path("api/queues/status/", FairQueueOverviewAPIView.as_view(), name="api_fair_queue_status"),
    path("api/queues/config/", QueueConfigAPIView.as_view(), name="api_fair_queue_config"),
    path("api/tasks/restaurant/<int:job_id>/", RestaurantTaskExecuteAPIView.as_view(), name="api_task_restaurant_execute"),
    path("api/tasks/reviews/<int:job_id>/", ReviewTaskExecuteAPIView.as_view(), name="api_task_reviews_execute"),
    path("api/parser/reparse/<str:request_id>/", ReparseBatchDataAPIView.as_view(), name="api_parser_reparse"),

    # Step 6: Failed Jobs Recovery -> Verify Statuses & Requeue
    path("api/failed-jobs/", FailedJobsStatusAPIView.as_view(), name="api_failed_jobs_status"),
    path("api/failed-jobs/requeue/", FailedJobsRequeueAPIView.as_view(), name="api_failed_jobs_requeue"),
    path("api/failed-jobs/requeue/<str:request_id>/", FailedJobsRequeueAPIView.as_view(), name="api_failed_jobs_requeue_batch"),
    path("api/failed-jobs/<str:request_id>/", FailedJobsStatusAPIView.as_view(), name="api_failed_jobs_status_batch"),

    # Step 7: Worker Completion Verification, Progress, Data Preview & CSV Export
    path("api/scrape-status/<str:request_id>/", ScrapeStatusAPIView.as_view(), name="api_scrape_status"),
    path("api/batches/<str:request_id>/jobs/", BatchJobsListAPIView.as_view(), name="api_batch_jobs_list"),
    path("api/scrape-data/<str:request_id>/", ScrapeDataAPIView.as_view(), name="api_scrape_data"),
    path("api/export-csv/<str:request_id>/", ExportCsvAPIView.as_view(), name="api_export_csv"),

    # Batch Lifecycle & History
    path("api/completed-batches/", CompletedBatchesAPIView.as_view(), name="api_completed_batches"),
    path("api/terminate-batch/<str:request_id>/", TerminateBatchAPIView.as_view(), name="api_terminate_batch"),
    path("api/delete-batch/<str:request_id>/", DeleteBatchAPIView.as_view(), name="api_delete_batch"),
    path("api/cancel-batch/<str:request_id>/", DeleteBatchAPIView.as_view(), name="api_cancel_batch"),

    # Metadata & Operations
    path("api/collection-stats/", CollectionStatsAPIView.as_view(), name="api_collection_stats"),
    path("api/get-schema-fields/", SchemaFieldsAPIView.as_view(), name="api_schema_fields"),
    path("api/test-slack-alert/", TestSlackAlertAPIView.as_view(), name="api_test_slack_alert"),

    # Internal Worker Dispatch Endpoints (called exclusively by standalone Celery workers)
    path("api/internal/worker/extract-urls/", InternalExtractUrlsView.as_view(), name="api_internal_worker_extract"),
    path("api/internal/worker/process-restaurant/", InternalProcessRestaurantView.as_view(), name="api_internal_worker_restaurant"),
    path("api/internal/worker/run-fair-feeder/", InternalFairFeederView.as_view(), name="api_internal_worker_feeder"),
    path("api/internal/worker/recover-failed/", InternalRecoverFailedView.as_view(), name="api_internal_worker_recover"),

    # Direct static assets serving for compiled React bundle in production
    re_path(
        r"^assets/(?P<path>.*)$",
        serve,
        {"document_root": getattr(settings, "FRONTEND_DIST_DIR", settings.ROOT_DIR / "frontend" / "dist") / "assets"},
    ),

    # Django Default Admin
    path("admin/", admin.site.urls),
]
