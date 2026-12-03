"""
Modular DRF Views package for Zomato-Scraper.
Contains all pipeline & domain implementation logic inside dedicated *_views.py files.
"""

from .alerts_views import TestSlackAlertAPIView, test_slack_alert_api
from .auth_views import (
    CurrentUserAPIView,
    GoogleAuthConfigAPIView,
    GoogleAuthLoginAPIView,
    LogoutAPIView,
    get_current_user,
    google_auth_callback,
    google_auth_config,
    logout_view,
)
from .base_task_views import (
    BaseTask,
    RestaurantDetailsTask,
    RestaurantPipelineOrchestrator,
    RestaurantReviewsTask,
)
from .batch_lifecycle_views import (
    CompletedBatchesAPIView,
    DeleteBatchAPIView,
    TerminateBatchAPIView,
    delete_batch_api,
    get_completed_batches_api,
    terminate_batch_api,
)
from .csrf_views import CsrfTokenAPIView, csrf_token_view
from .export_views import ExportCsvAPIView, export_csv_api
from .failed_jobs_views import (
    FailedJobsHandler,
    FailedJobsRequeueAPIView,
    FailedJobsStatusAPIView,
    failed_jobs_requeue_api,
    failed_jobs_status_api,
)
from .fair_queue_views import (
    FairQueue,
    FairQueueOverviewAPIView,
    QueueConfigAPIView,
    fair_queue_overview_api,
    queue_config_api,
)
from .fetch_location_views import FetchLocationsAPIView, fetch_locations_api, get_stored_locations
from .frontend_views import react_app_view
from .parser_views import (
    ALL_FIELDS,
    DEFAULT_FIELDS,
    EXAMPLE_SCHEMA_DOCUMENT,
    ReparseBatchDataAPIView,
    build_delivery_document,
    reparse_batch_data_api,
)
from .producer_views import (
    ProducerPushQueueAPIView,
    StartQueuedBatchAPIView,
    UserProducer,
    producer_push_queue_api,
    start_queued_batch_api,
)
from .restaurant_views import (
    RestaurantTaskExecuteAPIView,
    extract_restaurant_details,
    process_restaurant_pipeline_job,
    restaurant_task_execute_api,
)
from .review_views import (
    ReviewTaskExecuteAPIView,
    extract_restaurant_reviews,
    generate_review_api_urls,
    review_task_execute_api,
)
from .schema_views import SchemaFieldsAPIView, get_schema_fields_api
from .scrape_data_views import ScrapeDataAPIView, get_scrape_data_api
from .scrape_status_views import (
    BatchJobsListAPIView,
    ScrapeStatusAPIView,
    batch_jobs_list_api,
    scrape_status_api,
)
from .search_locations_views import (
    SearchLocationsAPIView,
    extract_locations_and_store,
    search_locations_api,
)
from .stats_views import CollectionStatsAPIView, get_collection_stats_api
from .url_extraction_views import (
    ExtractUrlsAPIView,
    StartScrapeAPIView,
    UserURLExtractor,
    extract_urls_api,
    start_scrape_api,
)
from .worker_manager_views import (
    WorkerManager,
    WorkerManagerAssignAPIView,
    WorkerManagerStatusAPIView,
    worker_manager_assign_api,
    worker_manager_status_api,
)

__all__ = [
    "react_app_view",
    "CsrfTokenAPIView",
    "csrf_token_view",
    "GoogleAuthConfigAPIView",
    "GoogleAuthLoginAPIView",
    "CurrentUserAPIView",
    "LogoutAPIView",
    "google_auth_config",
    "google_auth_callback",
    "get_current_user",
    "logout_view",
    "SearchLocationsAPIView",
    "extract_locations_and_store",
    "search_locations_api",
    "FetchLocationsAPIView",
    "get_stored_locations",
    "fetch_locations_api",
    "StartScrapeAPIView",
    "ExtractUrlsAPIView",
    "UserURLExtractor",
    "start_scrape_api",
    "extract_urls_api",
    "ProducerPushQueueAPIView",
    "StartQueuedBatchAPIView",
    "UserProducer",
    "producer_push_queue_api",
    "start_queued_batch_api",
    "BaseTask",
    "RestaurantDetailsTask",
    "RestaurantReviewsTask",
    "RestaurantPipelineOrchestrator",
    "RestaurantTaskExecuteAPIView",
    "restaurant_task_execute_api",
    "extract_restaurant_details",
    "process_restaurant_pipeline_job",
    "ReviewTaskExecuteAPIView",
    "review_task_execute_api",
    "generate_review_api_urls",
    "extract_restaurant_reviews",
    "DEFAULT_FIELDS",
    "ALL_FIELDS",
    "EXAMPLE_SCHEMA_DOCUMENT",
    "build_delivery_document",
    "ReparseBatchDataAPIView",
    "reparse_batch_data_api",
    "FairQueue",
    "FairQueueOverviewAPIView",
    "QueueConfigAPIView",
    "fair_queue_overview_api",
    "queue_config_api",
    "WorkerManagerStatusAPIView",
    "WorkerManagerAssignAPIView",
    "WorkerManager",
    "worker_manager_status_api",
    "worker_manager_assign_api",
    "FailedJobsHandler",
    "FailedJobsStatusAPIView",
    "FailedJobsRequeueAPIView",
    "failed_jobs_status_api",
    "failed_jobs_requeue_api",
    "ScrapeStatusAPIView",
    "BatchJobsListAPIView",
    "scrape_status_api",
    "batch_jobs_list_api",
    "ScrapeDataAPIView",
    "get_scrape_data_api",
    "ExportCsvAPIView",
    "export_csv_api",
    "CompletedBatchesAPIView",
    "TerminateBatchAPIView",
    "DeleteBatchAPIView",
    "get_completed_batches_api",
    "terminate_batch_api",
    "delete_batch_api",
    "CollectionStatsAPIView",
    "get_collection_stats_api",
    "SchemaFieldsAPIView",
    "get_schema_fields_api",
    "TestSlackAlertAPIView",
    "test_slack_alert_api",
]
