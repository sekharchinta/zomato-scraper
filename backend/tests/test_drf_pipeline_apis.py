"""
tests/test_drf_pipeline_apis.py
End-to-end verification for Modular DRF Views, Pipeline APIs, Celery Queues, and BaseTask Orchestration:
1. search_locations_views.py (POST/GET) -> saves into LatLongData
2. fetch_location_views.py (GET /api/locations/) -> fetches saved locations (user-scoped)
3. url_extraction_views.py (POST /api/extract-urls/) -> extracts restaurant URLs into zomato_jobs
4. producer_views.py (POST /api/producer/push-queue/<id>/) -> pushes pending DB jobs to Celery Redis queue
5. base_task_views.py (RestaurantDetailsTask + RestaurantReviewsTask + RestaurantPipelineOrchestrator) -> DB persistence & status verification
6. worker_manager_views.py (GET status, POST assign workers -> triggers Bounded Fair-Feeder)
7. failed_jobs_views.py (GET failed jobs, POST requeue by status: details_failed / reviews_failed, max 3 retries)
8. scrape_status_views.py (GET /api/batches/<id>/jobs/, status completion verification)
"""

import json
from unittest.mock import MagicMock, patch

from django.contrib.auth.models import User
from django.test import TransactionTestCase
from redis import Redis

from scraper_app.models import LatLongData, RestaurantJob, RestaurantRecord, ScrapeBatch, UserProfile
from scraper_app.views.base_task_views import RestaurantPipelineOrchestrator
from scraper_app.views.fair_queue_views import (
    FairQueue,
    get_celery_broker_connection,
    get_redis_connection,
)


class TestModularDRFPipelineAPIs(TransactionTestCase):
    def setUp(self):
        self.conn: Redis = get_redis_connection()
        self.broker_conn: Redis = get_celery_broker_connection()
        if int(self.conn.connection_pool.connection_kwargs.get("db", 1)) != 1:
            self.conn.flushdb()
        if int(self.broker_conn.connection_pool.connection_kwargs.get("db", 3)) not in (1, 3, 4):
            self.broker_conn.flushdb()
        FairQueue.resolve_queue("zomato", broker_connection=self.broker_conn).empty()
        FairQueue.resolve_queue("zomato_extraction", broker_connection=self.broker_conn).empty()

        User.objects.filter(username__in=["drf_alice", "drf_bob"]).delete()
        self.user_a = User.objects.create_user(username="drf_alice", email="drf_alice@example.com", password="pw")
        UserProfile.objects.create(user=self.user_a, google_id="g_drf_alice")

        self.user_b = User.objects.create_user(username="drf_bob", email="drf_bob@example.com", password="pw")
        UserProfile.objects.create(user=self.user_b, google_id="g_drf_bob")

        self.client_a = self.client_class()
        self.client_a.force_login(self.user_a)

        self.client_b = self.client_class()
        self.client_b.force_login(self.user_b)

        self.client_anon = self.client_class()

    def tearDown(self):
        if int(self.conn.connection_pool.connection_kwargs.get("db", 1)) != 1:
            self.conn.flushdb()
        if int(self.broker_conn.connection_pool.connection_kwargs.get("db", 3)) not in (1, 3, 4):
            self.broker_conn.flushdb()
        FairQueue.resolve_queue("zomato", broker_connection=self.broker_conn).empty()
        FairQueue.resolve_queue("zomato_extraction", broker_connection=self.broker_conn).empty()

    def test_01_unauthenticated_pipeline_apis_return_401(self):
        """Verifies ApiSessionAuthentication returns 401 JSON error for anonymous requests."""
        for method, url in [
            ("get", "/api/locations/"),
            ("post", "/api/extract-urls/"),
            ("get", "/api/worker-manager/status/"),
            ("post", "/api/worker-manager/assign/"),
            ("get", "/api/failed-jobs/"),
            ("post", "/api/failed-jobs/requeue/"),
        ]:
            resp = getattr(self.client_anon, method)(url)
            self.assertEqual(resp.status_code, 401, f"Expected 401 on {method.upper()} {url}")
            data = resp.json()
            self.assertEqual(data.get("status"), "error")
            self.assertEqual(data.get("code"), "unauthenticated")

    @patch("scraper_app.views.search_locations_views.ZomatoScraper")
    def test_02_search_locations_and_fetch_locations_user_scoped(self, mock_scraper_cls):
        """SearchLocationsAPIView stores locations in LatLongData; FetchLocationsAPIView scopes to owner."""
        mock_scraper = mock_scraper_cls.return_value
        mock_scraper.get_location_suggestions.return_value = [
            {
                "entity_id": "304",
                "entity_type": "subzone",
                "entity_title": "Indiranagar",
                "entity_name": "Indiranagar, Bengaluru",
                "latitude": 12.9716,
                "longitude": 77.5946,
                "raw_suggestion": {"cityName": "Bengaluru"},
            }
        ]

        post_resp = self.client_a.post(
            "/api/search-locations/",
            data=json.dumps({"query": "Bengaluru"}),
            content_type="application/json",
        )
        self.assertEqual(post_resp.status_code, 201)
        pdata = post_resp.json()
        self.assertEqual(pdata["status"], "success")
        req_id = pdata["request_id"]
        self.assertGreaterEqual(LatLongData.objects.filter(requestid=req_id, user=self.user_a).count(), 2)

        fetch_a = self.client_a.get(f"/api/locations/?request_id={req_id}&exclude_all=true")
        self.assertEqual(fetch_a.status_code, 200)
        fa_data = fetch_a.json()
        self.assertEqual(fa_data["total"], 1)
        self.assertEqual(fa_data["locations"][0]["entity_title"], "Indiranagar")

        fetch_b = self.client_b.get(f"/api/locations/?request_id={req_id}")
        self.assertEqual(fetch_b.status_code, 200)
        self.assertEqual(fetch_b.json()["total"], 0)

    @patch("scraper_app.views.url_extraction_views.fetch_city_html_fallback", return_value=[])
    @patch("scraper_app.views.url_extraction_views.get_active_scraper")
    def test_03_extract_urls_stages_pending_jobs_then_producer_pushes_to_celery_queue(
        self, mock_get_scraper, mock_html_fallback
    ):
        """Step 3 & 4: ExtractUrlsAPIView creates pending DB jobs; ProducerPushQueueAPIView pushes to Celery."""
        mock_scraper = MagicMock()
        mock_scraper.resolve_location.return_value = {
            "entity_id": "123",
            "entity_type": "subzone",
            "city_name": "Hyderabad",
            "location_name": "Madhapur",
            "exact_location_url": "https://www.zomato.com/hyderabad/restaurants",
        }
        mock_scraper.ensure_csrf_token.return_value = "fake_csrf"
        mock_scraper.build_restaurants_payload.return_value = {}
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "sections": {
                "SECTION_SEARCH_RESULT": [
                    {"restaurant": {"id": 8801, "name": "DRF Bistro"}, "page_url": "/hyderabad/drf-bistro/info"},
                    {"restaurant": {"id": 8802, "name": "DRF Cafe"}, "page_url": "/hyderabad/drf-cafe/info"},
                ],
                "SECTION_SEARCH_META_INFO": {"hasMore": False},
            }
        }
        mock_scraper.session.post.return_value = mock_resp
        mock_get_scraper.return_value = mock_scraper

        extract_resp = self.client_a.post(
            "/api/extract-urls/",
            data=json.dumps(
                {
                    "city": "Hyderabad",
                    "location": {"entity_title": "Madhapur", "latitude": 17.448, "longitude": 78.391},
                    "push_to_queue": False,
                }
            ),
            content_type="application/json",
        )
        self.assertEqual(extract_resp.status_code, 200)
        edata = extract_resp.json()
        batch_id = edata["batch_id"]
        self.assertEqual(edata["pending_jobs_in_db"], 2)
        self.assertFalse(edata["pushed_to_queue"])

        forbidden_push = self.client_b.post(f"/api/producer/push-queue/{batch_id}/")
        self.assertEqual(forbidden_push.status_code, 403)

        push_resp = self.client_a.post(f"/api/producer/push-queue/{batch_id}/")
        self.assertEqual(push_resp.status_code, 200)
        push_data = push_resp.json()
        self.assertEqual(push_data["enqueued_jobs"], 2)
        self.assertEqual(push_data["queue"], "zomato")

        self.assertEqual(self.broker_conn.llen("zomato"), 2)
        self.assertFalse(RestaurantJob.objects.filter(batch_id=batch_id, celery_task_id="").exists())

    def test_04_base_task_orchestrator_executes_details_and_reviews_and_updates_db(self):
        """Step 5 & 7: BaseTask orchestrator runs details + reviews stages and persists to PostgreSQL."""
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Jubilee Hills",
            total_restaurants=1,
            status="processing_restaurants",
        )
        job = RestaurantJob.objects.create(
            batch=batch,
            name="BaseTask Test Kitchen",
            page_url="/hyderabad/basetask-kitchen/info",
            stage="pending",
        )

        mock_scraper = MagicMock()
        mock_details = (
            {
                "page_data": {
                    "sections": {
                        "SECTION_BASIC_INFO": {"res_id": 9101, "name": "BaseTask Test Kitchen", "rating": {"aggregate_rating": "4.6"}},
                        "SECTION_RES_DETAILS": {"Cuisines": {"cuisines": [{"name": "South Indian"}]}},
                    }
                }
            },
            9101,
            "BaseTask Test Kitchen",
        )
        mock_reviews = [{"reviewId": 1, "rating": 5, "reviewText": "Great food", "userName": "Tester"}]

        with patch("scraper_app.views.restaurant_views.extract_restaurant_details", return_value=mock_details), \
             patch("scraper_app.views.review_views.extract_restaurant_reviews", return_value=mock_reviews):
            orchestrator = RestaurantPipelineOrchestrator(scraper_factory=lambda: mock_scraper)
            res = orchestrator.execute(
                batch_id=str(batch.requestid),
                job_record_id=job.id,
                restaurant_url=job.page_url,
                name=job.name,
                city=batch.city,
                location=batch.location,
                max_review_pages=1,
            )

        self.assertEqual(res["status"], "success")
        self.assertEqual(res["reviews_count"], 1)

        job.refresh_from_db()
        batch.refresh_from_db()
        self.assertEqual(job.stage, "completed")
        self.assertEqual(job.restaurant_id, 9101)
        self.assertEqual(batch.completed_jobs, 1)
        self.assertEqual(batch.progress, 100)
        self.assertTrue(RestaurantRecord.objects.filter(requestid=batch, restaurant_id=9101).exists())

        jobs_resp = self.client_a.get(f"/api/batches/{batch.batch_id}/jobs/")
        self.assertEqual(jobs_resp.status_code, 200)
        self.assertEqual(jobs_resp.json()["stage_breakdown"].get("completed"), 1)

        status_resp = self.client_a.get(f"/api/scrape-status/{batch.batch_id}/")
        self.assertEqual(status_resp.status_code, 200)
        self.assertEqual(status_resp.json()["task_status"], "completed")

    def test_05_worker_manager_status_and_fair_feeder_assignment(self):
        """WorkerManagerStatusAPIView inspects Celery queues; WorkerManagerAssignAPIView feeds pending jobs."""
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="processing_restaurants",
            total_restaurants=1,
        )
        RestaurantJob.objects.create(
            batch=batch,
            name="WM Test Place",
            page_url="/hyderabad/wm-test/info",
            stage="pending",
        )

        status_resp = self.client_a.get("/api/worker-manager/status/")
        self.assertEqual(status_resp.status_code, 200)
        sdata = status_resp.json()
        self.assertEqual(sdata["worker_engine"], "celery")
        self.assertEqual(sdata["broker"], "redis")
        self.assertEqual(sdata["queue"], "zomato")
        self.assertIn("fair-feeder-every-1-minute", sdata["beat_schedule"])
        self.assertIn("recover-failed-jobs-every-5-minutes", sdata["beat_schedule"])

        forbidden_assign = self.client_a.post(
            "/api/worker-manager/assign/",
            data=json.dumps({"queue_name": f"user_{self.user_b.id}", "mode": "notify"}),
            content_type="application/json",
        )
        self.assertEqual(forbidden_assign.status_code, 403)

        assign_resp = self.client_a.post(
            "/api/worker-manager/assign/",
            data=json.dumps({"mode": "burst", "workers_per_user": 1}),
            content_type="application/json",
        )
        self.assertEqual(assign_resp.status_code, 200)
        adata = assign_resp.json()
        self.assertEqual(adata["fed_jobs"], 1)
        self.assertEqual(adata["queued_jobs"], 1)

    def test_06_failed_jobs_status_and_requeue_by_stage(self):
        """Step 6: FailedJobsStatusAPIView & FailedJobsRequeueAPIView requeue failed jobs with resume_stage."""
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Begumpet",
            total_restaurants=2,
            status="processing_restaurants",
        )
        job_det = RestaurantJob.objects.create(
            batch=batch,
            name="Failed Details Place",
            page_url="/hyderabad/failed-details/info",
            stage="details_failed",
        )
        job_rev = RestaurantJob.objects.create(
            batch=batch,
            restaurant_id=7771,
            name="Failed Reviews Place",
            page_url="/hyderabad/failed-reviews/info",
            stage="reviews_failed",
        )

        list_resp = self.client_a.get(f"/api/failed-jobs/{batch.batch_id}/")
        self.assertEqual(list_resp.status_code, 200)
        self.assertEqual(list_resp.json()["total"], 2)
        self.assertEqual(list_resp.json()["max_retries"], 3)

        forbidden_req = self.client_b.post(f"/api/failed-jobs/requeue/{batch.batch_id}/")
        self.assertEqual(forbidden_req.status_code, 403)

        requeue_resp = self.client_a.post(f"/api/failed-jobs/requeue/{batch.batch_id}/")
        self.assertEqual(requeue_resp.status_code, 200)
        rdata = requeue_resp.json()
        self.assertEqual(rdata["requeued_count"], 2)

        job_det.refresh_from_db()
        job_rev.refresh_from_db()
        self.assertTrue(job_det.secondary_attempt_done)
        self.assertTrue(job_rev.secondary_attempt_done)
        self.assertEqual(job_det.retries_count, 0)
        self.assertEqual(job_rev.retries_count, 0)
        self.assertEqual(job_det.stage, "pending")
        self.assertEqual(job_rev.stage, "pending")

        q_root = FairQueue.resolve_queue("zomato", connection=self.conn, broker_connection=self.broker_conn)
        enqueued_msgs = [
            kwargs for _, kwargs in q_root.get_queued_messages()
            if str(kwargs.get("batch_id")) == str(batch.requestid)
        ]
        self.assertEqual(len(enqueued_msgs), 2)
        stages_by_url = {m["restaurant_url"]: m["resume_stage"] for m in enqueued_msgs}
        self.assertEqual(stages_by_url["/hyderabad/failed-details/info"], "details_failed")
        self.assertEqual(stages_by_url["/hyderabad/failed-reviews/info"], "reviews_failed")
