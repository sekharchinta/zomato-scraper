"""Unit tests for internal RedisTimeSeries monitoring endpoint."""

from datetime import timedelta

from django.test import TestCase, override_settings
from django.utils import timezone

from scraper_app.models import RestaurantJob, RestaurantRecord, ScrapeBatch


@override_settings(WORKER_INTERNAL_SECRET="test-monitoring-secret")
class TestRedisTimeseriesMetricsEndpoint(TestCase):
    URL = "/internal/metrics/redis-timeseries/"

    def test_requires_valid_internal_secret(self):
        self.assertEqual(self.client.get(self.URL).status_code, 401)
        self.assertEqual(
            self.client.get(self.URL, HTTP_X_INTERNAL_METRICS_SECRET="wrong").status_code,
            401,
        )

    def test_returns_aggregate_batch_job_totals_and_postgres_sections(self):
        baseline_resp = self.client.get(self.URL, HTTP_X_INTERNAL_METRICS_SECRET="test-monitoring-secret")
        self.assertEqual(baseline_resp.status_code, 200)
        baseline = baseline_resp.json()

        active_batch = ScrapeBatch.objects.create(
            city="Bengaluru",
            location="Koramangala",
            status="in_progress",
            total_restaurants=10,
            scraped_details=4,
            scraped_reviews=12,
        )
        old_time = timezone.now() - timedelta(minutes=15)
        ScrapeBatch.objects.filter(pk=active_batch.pk).update(updated_at=old_time)

        done_batch = ScrapeBatch.objects.create(
            city="Bengaluru",
            location="Indiranagar",
            status="completed",
            total_restaurants=5,
            scraped_details=5,
            scraped_reviews=20,
        )

        # Unpushed DB backlog (celery_task_id="") should not be counted in pushed-queue metrics.
        RestaurantJob.objects.create(
            batch=active_batch,
            page_url="https://example.com/r0",
            stage="pending",
            celery_task_id="",
            retries_count=0,
        )
        # Pushed to queue (waiting / active, completed, failed)
        RestaurantJob.objects.create(
            batch=active_batch,
            page_url="https://example.com/r1",
            stage="queued",
            celery_task_id="pushed-task-1",
            retries_count=1,
        )
        RestaurantJob.objects.create(
            batch=active_batch,
            page_url="https://example.com/r1b",
            stage="processing_details",
            celery_task_id="pushed-task-1b",
            retries_count=0,
        )
        RestaurantJob.objects.create(
            batch=active_batch,
            page_url="https://example.com/r2",
            stage="completed",
            celery_task_id="pushed-task-2",
            retries_count=0,
        )
        RestaurantJob.objects.create(
            batch=done_batch,
            page_url="https://example.com/r3",
            stage="failed_all_retries",
            celery_task_id="pushed-task-3",
            retries_count=3,
        )
        RestaurantJob.objects.create(
            batch=active_batch,
            page_url="https://example.com/r4",
            stage="details_failed",
            celery_task_id="pushed-task-4",
            retries_count=1,
        )
        RestaurantRecord.objects.create(
            requestid=done_batch,
            pageurl="https://example.com/r2",
            name="Test Place",
        )

        resp = self.client.get(self.URL, HTTP_X_INTERNAL_METRICS_SECRET="test-monitoring-secret")
        self.assertEqual(resp.status_code, 200)
        payload = resp.json()

        self.assertEqual(payload["queued"] - baseline["queued"], 2)
        self.assertEqual(payload["completed"] - baseline["completed"], 1)
        self.assertEqual(payload["failed"] - baseline["failed"], 2)

        self.assertEqual(payload["batches_by_status"]["in_progress"] - baseline["batches_by_status"]["in_progress"], 1)
        self.assertEqual(payload["batches_by_status"]["completed"] - baseline["batches_by_status"]["completed"], 1)
        self.assertEqual(payload["batches_by_status"]["queued"] - baseline["batches_by_status"]["queued"], 0)

        self.assertEqual(payload["jobs_by_stage"]["pending"] - baseline["jobs_by_stage"]["pending"], 1)
        self.assertEqual(payload["jobs_by_stage"]["queued"] - baseline["jobs_by_stage"]["queued"], 1)
        self.assertEqual(payload["jobs_by_stage"]["completed"] - baseline["jobs_by_stage"]["completed"], 1)
        self.assertEqual(
            payload["jobs_by_stage"]["failed_all_retries"] - baseline["jobs_by_stage"]["failed_all_retries"],
            1,
        )
        self.assertEqual(
            payload["jobs_by_stage"]["processing_details"] - baseline["jobs_by_stage"]["processing_details"],
            1,
        )

        totals = payload["totals"]
        b_totals = baseline["totals"]
        self.assertEqual(totals["batches"] - b_totals["batches"], 2)
        self.assertEqual(totals["restaurants_discovered"] - b_totals["restaurants_discovered"], 15)
        self.assertEqual(totals["restaurants_stored"] - b_totals["restaurants_stored"], 1)
        self.assertEqual(totals["details_scraped"] - b_totals["details_scraped"], 9)
        self.assertEqual(totals["reviews_scraped"] - b_totals["reviews_scraped"], 32)
        self.assertEqual(totals["job_retries"] - b_totals["job_retries"], 5)
        self.assertGreaterEqual(totals["oldest_active_batch_age_seconds"], 800)

        pg = payload["postgres"]
        self.assertIn("connections_total", pg)
        self.assertIn("connections_active", pg)
        self.assertIn("db_size_bytes", pg)
        self.assertGreaterEqual(pg["connections_total"], 0)
