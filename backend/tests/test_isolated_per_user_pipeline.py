"""
tests/test_isolated_per_user_pipeline.py

End-to-End Verification for Multi-User Concurrent Pipeline on Celery + Redis + Beat:
1. UserProducer: Scoped per-user batch advancement (User A advancing skips User B's queued batch).
2. Bounded Fair-Feeder: Interleaves multiple users' pending DB jobs fairly into 'zomato'.
3. UserURLExtractor: Concurrent per-user URL discovery with separate ZomatoScraper sessions.
4. FailedJobsHandler: Scoped recovery and max-3-retries enforcement.
5. Celery Task Retry: process_restaurant_task retries max 3 times, then writes fallback & settles batch.
6. Celery Beat Triggers: run_fair_feeder & recover_failed_restaurant_jobs configured and executable.
7. Batch-Scoped Clear & No Double-Enqueue: clear_batch_from_zomato_queue preserves sibling batches.
"""

import threading
from unittest.mock import MagicMock, patch

from django.conf import settings
from django.contrib.auth.models import User
from django.test import TransactionTestCase, override_settings
from redis import Redis

from scraper_app.models import RestaurantJob, RestaurantRecord, ScrapeBatch, UserProfile
from scraper_app.tasks import (
    process_restaurant_task,
    recover_failed_restaurant_jobs,
    run_fair_feeder,
)
from scraper_app.views.failed_jobs_views import MAX_JOB_RETRIES, FailedJobsHandler
from scraper_app.views.fair_queue_views import (
    FAIR_CURSOR_KEY,
    FairQueue,
    clear_batch_from_zomato_queue,
    feed_zomato_queue,
    get_celery_broker_connection,
    get_redis_connection,
)
from scraper_app.views.producer_views import (
    UserProducer,
    dispatch_scrape_request,
    push_urls_to_queue,
    start_queued_batch,
)
from scraper_app.views.url_extraction_views import UserURLExtractor


class TestIsolatedPerUserPipeline(TransactionTestCase):
    def setUp(self):
        self.conn: Redis = get_redis_connection()
        self.broker_conn: Redis = get_celery_broker_connection()
        self._cleanup_redis()

        User.objects.filter(username__in=["iso_alice", "iso_bob"]).delete()
        self.user_a = User.objects.create_user(username="iso_alice", email="iso_alice@example.com", password="pw")
        UserProfile.objects.create(user=self.user_a, google_id="g_iso_alice")

        self.user_b = User.objects.create_user(username="iso_bob", email="iso_bob@example.com", password="pw")
        UserProfile.objects.create(user=self.user_b, google_id="g_iso_bob")

    def tearDown(self):
        self._cleanup_redis()

    def _cleanup_redis(self):
        if int(self.conn.connection_pool.connection_kwargs.get("db", 1)) != 1:
            self.conn.flushdb()
        if int(self.broker_conn.connection_pool.connection_kwargs.get("db", 3)) not in (1, 3, 4):
            self.broker_conn.flushdb()
        else:
            FairQueue.resolve_queue("zomato", broker_connection=self.broker_conn).empty()
            FairQueue.resolve_queue("zomato_extraction", broker_connection=self.broker_conn).empty()
            self.conn.delete(FAIR_CURSOR_KEY)

    def test_01_user_producer_isolation_and_scoped_batch_advancement(self):
        """UserProducer completing User A's batch must advance ONLY User A's queued batch, never User B's."""
        prod_a = UserProducer(user=self.user_a)
        batch_a_active = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="processing_restaurants",
        )
        batch_a_next = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Gachibowli",
            status="queued",
        )
        batch_b_queued = ScrapeBatch.objects.create(
            user=self.user_b,
            city="Bengaluru",
            location="Koramangala",
            status="queued",
        )

        ScrapeBatch.objects.filter(pk=batch_b_queued.pk).update(created_at=batch_a_next.created_at)

        next_started = prod_a.complete_or_terminate_batch_and_advance(batch_a_active, status="completed")
        self.assertIsNotNone(next_started)
        self.assertEqual(next_started.requestid, batch_a_next.requestid)

        batch_a_next.refresh_from_db()
        batch_b_queued.refresh_from_db()
        self.assertEqual(batch_a_next.status, "processing_restaurants")
        self.assertEqual(batch_b_queued.status, "queued")

        q_ext = FairQueue.resolve_queue("zomato_extraction", broker_connection=self.broker_conn)
        self.assertEqual(q_ext.count, 1)
        _, msg_kwargs = q_ext.get_queued_messages()[0]
        self.assertEqual(str(msg_kwargs.get("batch_id")), str(batch_a_next.requestid))
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch_a_next.requestid)

    def test_02_fair_feeder_interleaves_multi_user_jobs_in_single_queue(self):
        """Bounded Fair-Feeder interleaves User A & User B into 'zomato' while keeping excess pending in DB."""
        batch_a = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="A",
            status="processing_restaurants",
        )
        batch_b = ScrapeBatch.objects.create(
            user=self.user_b,
            city="Mumbai",
            location="B",
            status="processing_restaurants",
        )

        for idx in range(24):
            RestaurantJob.objects.create(
                batch=batch_a,
                name=f"A-{idx}",
                page_url=f"https://www.zomato.com/hyd/a-{idx}/info",
                stage="pending",
            )
            RestaurantJob.objects.create(
                batch=batch_b,
                name=f"B-{idx}",
                page_url=f"https://www.zomato.com/bom/b-{idx}/info",
                stage="pending",
            )

        res = feed_zomato_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(res["active_users"], 2)
        self.assertEqual(res["fed_jobs"], 40)

        q_root = FairQueue.resolve_queue("zomato", broker_connection=self.broker_conn)
        self.assertEqual(q_root.count, 40)
        self.assertEqual(RestaurantJob.objects.filter(batch=batch_a, celery_task_id="").count(), 4)
        self.assertEqual(RestaurantJob.objects.filter(batch=batch_b, celery_task_id="").count(), 4)

        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch_a.requestid)
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch_b.requestid)

    def test_03_concurrent_user_url_extractors_isolated_sessions_and_single_queue(self):
        """User A and User B UserURLExtractors run concurrently in separate threads and feed into 'zomato'."""
        batch_a = ScrapeBatch.objects.create(user=self.user_a, city="Hyderabad", location="Banjara Hills")
        batch_b = ScrapeBatch.objects.create(user=self.user_b, city="Bengaluru", location="Indiranagar")

        def make_fake_scraper(city_label, rest_slug):
            scraper = MagicMock()
            scraper.config.request_timeout = 5
            scraper.ensure_csrf_token.return_value = f"csrf_{city_label}"
            scraper.build_restaurants_payload.return_value = {"context": "delivery"}
            scraper.session.cookies = MagicMock()
            scraper.resolve_location.return_value = {
                "city_id": "6" if city_label == "Hyderabad" else "4",
                "entity_id": "6" if city_label == "Hyderabad" else "4",
                "entity_type": "city",
                "delivery_subzone_id": 100,
                "latitude": 17.41,
                "longitude": 78.44,
            }
            resp = MagicMock()
            resp.status_code = 200
            resp.json.return_value = {
                "sections": {
                    "SECTION_SEARCH_RESULT": [
                        {
                            "info": {
                                "resId": 101 if city_label == "Hyderabad" else 202,
                                "name": f"{city_label} Kitchen",
                                "url": f"https://www.zomato.com{rest_slug}",
                            }
                        }
                    ],
                    "SECTION_SEARCH_META_INFO": {"searchMetaData": {"hasMore": False, "totalResults": 1}},
                }
            }
            scraper.session.post.return_value = resp
            return scraper

        scraper_map = {
            "Hyderabad": make_fake_scraper("Hyderabad", "/hyderabad/hyd-kitchen/info"),
            "Bengaluru": make_fake_scraper("Bengaluru", "/bangalore/blr-kitchen/info"),
        }
        lock = threading.Lock()
        call_order = []

        def fake_get_active_scraper():
            with lock:
                key = "Hyderabad" if "Hyderabad" not in call_order else "Bengaluru"
                call_order.append(key)
                return scraper_map[key]

        results = {}
        errors = []

        def run_extractor(user_obj, batch_obj, city_name, loc_name):
            try:
                extractor = UserURLExtractor(batch_id=str(batch_obj.requestid), user_id=user_obj.id)
                results[user_obj.id] = extractor.run(
                    city=city_name,
                    locations_list=[{"entity_title": loc_name, "latitude": 17.41, "longitude": 78.44}],
                    location_raw=loc_name,
                    location_title=loc_name,
                    max_pages=1,
                )
            except Exception as exc:
                errors.append(exc)

        with patch("scraper_app.views.url_extraction_views.get_active_scraper", side_effect=fake_get_active_scraper), \
             patch("scraper_app.views.url_extraction_views.fetch_city_html_fallback", return_value=[]):
            t_a = threading.Thread(target=run_extractor, args=(self.user_a, batch_a, "Hyderabad", "Banjara Hills"))
            t_b = threading.Thread(target=run_extractor, args=(self.user_b, batch_b, "Bengaluru", "Indiranagar"))
            t_a.start()
            t_b.start()
            t_a.join(timeout=15)
            t_b.join(timeout=15)

        self.assertEqual(errors, [])
        self.assertEqual(results[self.user_a.id]["status"], "success")
        self.assertEqual(results[self.user_b.id]["status"], "success")
        self.assertIsNone(results[self.user_a.id]["dispatch"])
        self.assertIsNone(results[self.user_b.id]["dispatch"])
        self.assertEqual(RestaurantJob.objects.filter(batch=batch_a, celery_task_id="").count(), 1)
        self.assertEqual(RestaurantJob.objects.filter(batch=batch_b, celery_task_id="").count(), 1)

        q_root = FairQueue.resolve_queue("zomato", broker_connection=self.broker_conn)
        self.assertEqual(q_root.count, 0)

        beat_res = run_fair_feeder.apply().get()
        self.assertEqual(beat_res["feeder"]["status"], "fed")
        self.assertEqual(beat_res["feeder"]["fed_jobs"], 2)
        self.assertEqual(q_root.count, 2)
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch_a.requestid)
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch_b.requestid)

    def test_04_failed_jobs_handler_scoped_on_single_queue(self):
        """FailedJobsHandler scopes recovery by batch_id and leaves other batches untouched."""
        batch_a = ScrapeBatch.objects.create(user=self.user_a, city="Hyderabad", location="A", total_restaurants=1)
        batch_b = ScrapeBatch.objects.create(user=self.user_b, city="Mumbai", location="B", total_restaurants=1)
        job_rec_a = RestaurantJob.objects.create(batch=batch_a, name="Rest A", page_url="/a/info", stage="details_failed")
        job_rec_b = RestaurantJob.objects.create(batch=batch_b, name="Rest B", page_url="/b/info", stage="details_failed")

        handler = FailedJobsHandler(queues=["zomato"])
        self.assertEqual(handler.get_failed_counts()["zomato"], 2)
        res = handler.process_failed_jobs_for_batch(batch_id=str(batch_a.requestid))

        self.assertEqual(res["requeued_count"], 1)
        self.assertEqual(handler.get_failed_counts()["zomato"], 1)  # Only User B's failed job remains

        job_rec_a.refresh_from_db()
        job_rec_b.refresh_from_db()
        self.assertEqual(job_rec_a.stage, "queued")
        self.assertEqual(job_rec_a.retries_count, 0)
        self.assertTrue(job_rec_a.secondary_attempt_done)
        self.assertEqual(job_rec_b.stage, "details_failed")
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch_a.requestid)

    def test_05_celery_task_max_3_retries_and_fallback(self):
        """Phase 1 retries 3x -> pushes to zomato_failed; Beat recovers -> Phase 2 retries 3x -> failed_all_retries."""
        self.assertEqual(MAX_JOB_RETRIES, 3)
        self.broker_conn.delete("zomato_failed")
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Jubilee Hills",
            total_restaurants=1,
            status="processing_restaurants",
        )
        job = RestaurantJob.objects.create(
            batch=batch,
            restaurant_id=445566,
            name="Retry Test Grill",
            page_url="/hyderabad/retry-test-grill/info",
            stage="pending",
        )

        observed_countdowns = []
        orig_retry = process_restaurant_task.retry

        def capture_retry(*args, **kwargs):
            observed_countdowns.append(kwargs.get("countdown"))
            kwargs["countdown"] = 0
            return orig_retry(*args, **kwargs)

        task_kwargs = {
            "batch_id": str(batch.requestid),
            "job_record_id": job.id,
            "restaurant_url": job.page_url,
            "name": job.name,
            "city": batch.city,
            "location": batch.location,
        }

        # Phase 1: fails 3 retries -> sets stage='details_failed' & pushes to zomato_failed
        with patch("scraper_app.tasks.get_active_scraper", return_value=MagicMock()), \
             patch("scraper_app.views.restaurant_views.extract_restaurant_details", return_value=(None, None, "")), \
             patch("scraper_app.alerts.send_slack_message", return_value=(True, "ok")), \
             patch.object(process_restaurant_task, "retry", side_effect=capture_retry):
            res1 = process_restaurant_task.apply(kwargs=task_kwargs, throw=False)

        self.assertTrue(res1.failed())
        self.assertEqual(observed_countdowns, [1, 2, 4])
        job.refresh_from_db()
        batch.refresh_from_db()
        self.assertEqual(job.retries_count, 3)
        self.assertEqual(job.stage, "details_failed")
        self.assertFalse(job.secondary_attempt_done)
        self.assertEqual(int(self.broker_conn.llen("zomato_failed")), 1)
        self.assertEqual(batch.failed_jobs, 0)
        self.assertNotEqual(batch.status, "completed")

        # Beat recovery pops zomato_failed -> sets secondary_attempt_done=True, retries_count=0, stage='queued'
        rec_res = recover_failed_restaurant_jobs.apply().get()
        self.assertEqual(rec_res["requeued_count"], 1)
        self.assertEqual(int(self.broker_conn.llen("zomato_failed")), 0)
        job.refresh_from_db()
        self.assertTrue(job.secondary_attempt_done)
        self.assertEqual(job.retries_count, 0)
        self.assertEqual(job.stage, "queued")

        # Phase 2: resumes by status ('details_failed'), fails 3 retries -> permanent failed_all_retries + fallback
        observed_countdowns.clear()
        with patch("scraper_app.tasks.get_active_scraper", return_value=MagicMock()), \
             patch("scraper_app.views.restaurant_views.extract_restaurant_details", return_value=(None, None, "")), \
             patch("scraper_app.alerts.send_slack_message", return_value=(True, "ok")), \
             patch.object(process_restaurant_task, "retry", side_effect=capture_retry):
            res2 = process_restaurant_task.apply(
                kwargs={**task_kwargs, "resume_stage": "details_failed"},
                throw=False,
            )

        self.assertTrue(res2.failed())
        self.assertEqual(observed_countdowns, [1, 2, 4])
        job.refresh_from_db()
        batch.refresh_from_db()
        self.assertEqual(job.retries_count, 3)
        self.assertEqual(job.stage, "failed_all_retries")
        self.assertTrue(job.secondary_attempt_done)
        self.assertEqual(batch.failed_jobs, 1)
        self.assertEqual(batch.status, "completed")
        self.assertEqual(batch.progress, 100)

        fallback_rec = RestaurantRecord.objects.filter(requestid=batch, pageurl=job.page_url).first()
        self.assertIsNotNone(fallback_rec)
        self.assertEqual(fallback_rec.status, "failed_all_retries")
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)

    def test_06_celery_beat_triggers_fair_feeder_and_failed_recovery(self):
        """Verifies Celery Beat schedule routes (1m feeder / 5m failed recovery) and executes both tasks."""
        beat_sched = getattr(settings, "CELERY_BEAT_SCHEDULE", {})
        self.assertIn("fair-feeder-every-1-minute", beat_sched)
        self.assertIn("recover-failed-jobs-every-5-minutes", beat_sched)
        self.assertEqual(beat_sched["fair-feeder-every-1-minute"]["task"], "scraper_app.tasks.run_fair_feeder")
        self.assertEqual(float(beat_sched["fair-feeder-every-1-minute"]["schedule"]), 60.0)
        self.assertEqual(
            beat_sched["recover-failed-jobs-every-5-minutes"]["task"],
            "scraper_app.tasks.recover_failed_restaurant_jobs",
        )
        self.assertEqual(float(beat_sched["recover-failed-jobs-every-5-minutes"]["schedule"]), 300.0)

        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="processing_restaurants",
            total_restaurants=2,
        )
        RestaurantJob.objects.create(
            batch=batch,
            name="Beat Pending",
            page_url="/hyderabad/beat-pending/info",
            stage="pending",
        )
        failed_job = RestaurantJob.objects.create(
            batch=batch,
            name="Beat Failed",
            page_url="/hyderabad/beat-failed/info",
            stage="details_failed",
        )

        feeder_res = run_fair_feeder.apply().get()
        self.assertEqual(feeder_res["status"], "ok")
        self.assertEqual(feeder_res["feeder"]["fed_jobs"], 1)

        recovery_res = recover_failed_restaurant_jobs.apply().get()
        self.assertEqual(recovery_res["requeued_count"], 1)
        failed_job.refresh_from_db()
        self.assertEqual(failed_job.stage, "queued")
        self.assertEqual(failed_job.retries_count, 0)
        self.assertTrue(failed_job.secondary_attempt_done)

        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)

    def test_07_no_double_enqueue_and_batch_scoped_clear(self):
        """start_queued_batch does not double-enqueue extract_urls_task; clear removes only matching batch."""
        res = dispatch_scrape_request(
            city="Hyderabad",
            location_raw="Banjara Hills",
            user=self.user_a,
        )
        batch = ScrapeBatch.objects.get(batch_id=res["batch_id"])
        q_ext = FairQueue.resolve_queue("zomato_extraction", broker_connection=self.broker_conn)
        self.assertEqual(q_ext.count, 1)

        dup_res = start_queued_batch(batch)
        self.assertEqual(dup_res["status"], "success")
        self.assertEqual(q_ext.count, 1)

        for i in range(4):
            RestaurantJob.objects.create(
                batch=batch,
                name=f"Restaurant {i}",
                page_url=f"https://www.zomato.com/hyderabad/rest-{i}/info",
                stage="pending",
            )

        push_res = push_urls_to_queue(str(batch.requestid), batch_id=str(batch.batch_id), user_id=self.user_a.id)
        self.assertEqual(push_res["enqueued_jobs"], 4)
        self.assertEqual(push_res["queue"], "zomato")

        other_task = process_restaurant_task.apply_async(
            kwargs={"batch_id": "other-batch-keep", "job_record_id": 999, "restaurant_url": "/other"},
            queue="zomato",
        )
        q_root = FairQueue.resolve_queue("zomato", broker_connection=self.broker_conn)
        self.assertEqual(q_root.count, 5)

        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)
        self.assertEqual(q_root.count, 1)
        self.assertEqual(q_root.get_queued_messages()[0][0], other_task.id)
        q_root.empty()

    def test_08_admin_superuser_only_periodic_tasks_and_status_resume(self):
        """Queue limit lives on PeriodicTask (superusers only), keeps all beat fields, and Beat preserves edits."""
        import json
        from django_celery_beat.models import IntervalSchedule, PeriodicTask
        from scraper_app.beat_scheduler import ZomatoDatabaseScheduler
        from scraper_app.tasks import recover_failed_restaurant_jobs
        from scraper_app.views.fair_queue_views import get_configured_max_queue_jobs

        self.conn.delete("zomato:fair_feeder:max_jobs")
        PeriodicTask.objects.all().delete()
        every_1m, _ = IntervalSchedule.objects.get_or_create(every=60, period=IntervalSchedule.SECONDS)
        every_5m, _ = IntervalSchedule.objects.get_or_create(every=300, period=IntervalSchedule.SECONDS)
        feeder_pt = PeriodicTask.objects.create(
            interval=every_1m,
            name="fair-feeder-every-1-minute",
            task="scraper_app.tasks.run_fair_feeder",
            enabled=True,
        )
        recover_pt = PeriodicTask.objects.create(
            interval=every_5m,
            name="recover-failed-jobs-every-5-minutes",
            task="scraper_app.tasks.recover_failed_restaurant_jobs",
            enabled=True,
        )

        # Regular user & staff non-superuser must be blocked (403)
        self.client.force_login(self.user_a)
        self.assertEqual(self.client.get("/api/queues/config/").status_code, 403)
        self.assertEqual(
            self.client.post("/api/queues/config/", data='{"max_queue_jobs": 10}', content_type="application/json").status_code,
            403,
        )
        staff_only = User.objects.create_user(username="staff_no_su", password="p", is_staff=True, is_superuser=False)
        self.client.force_login(staff_only)
        self.assertEqual(self.client.get("/api/queues/config/").status_code, 403)
        self.assertEqual(self.client.get("/admin/django_celery_beat/periodictask/").status_code, 403)

        # Superuser sees Periodic Tasks index & change form with ALL django_celery_beat fields + Jobs Limit
        superuser = User.objects.create_superuser(username="root_su", email="su@test.com", password="p")
        self.client.force_login(superuser)
        admin_list_resp = self.client.get("/admin/django_celery_beat/periodictask/")
        self.assertEqual(admin_list_resp.status_code, 200)
        list_html = admin_list_resp.content.decode("utf-8")
        self.assertIn("fair-feeder-every-1-minute", list_html)
        self.assertIn("40 (default)", list_html)

        change_url = f"/admin/django_celery_beat/periodictask/{feeder_pt.pk}/change/"
        change_get = self.client.get(change_url)
        self.assertEqual(change_get.status_code, 200)
        change_html = change_get.content.decode("utf-8")
        self.assertIn("Jobs Limit Per Run", change_html)
        self.assertIn("Clocked", change_html)
        self.assertIn("Solar", change_html)

        # Superuser sets jobs_limit=12 on fair-feeder-every-1-minute right from PeriodicTask Admin
        save_resp = self.client.post(
            change_url,
            data={
                "name": feeder_pt.name,
                "task": feeder_pt.task,
                "jobs_limit": "12",
                "enabled": "on",
                "description": "",
                "interval": str(every_1m.pk),
                "crontab": "",
                "solar": "",
                "clocked": "",
                "start_time": "",
                "args": "[]",
                "kwargs": "{}",
                "headers": "{}",
            },
            follow=True,
        )
        self.assertEqual(save_resp.status_code, 200)
        feeder_pt.refresh_from_db()
        self.assertEqual(json.loads(feeder_pt.kwargs)["jobs_limit"], 12)
        self.assertEqual(get_configured_max_queue_jobs(connection=self.conn), 12)

        # Beat restart update_from_dict() must NOT overwrite existing Admin PeriodicTask edits
        from zomato_scraper.celery import app as celery_app

        sched = ZomatoDatabaseScheduler(app=celery_app)
        sched.update_from_dict(
            {
                "fair-feeder-every-1-minute": {
                    "task": "scraper_app.tasks.run_fair_feeder",
                    "schedule": 60.0,
                    "kwargs": {},
                }
            }
        )
        feeder_pt.refresh_from_db()
        self.assertEqual(json.loads(feeder_pt.kwargs)["jobs_limit"], 12)

        get_resp = self.client.get("/api/queues/config/")
        self.assertEqual(get_resp.status_code, 200)
        self.assertEqual(get_resp.json()["default_max_queue_jobs"], 40)
        self.assertEqual(get_resp.json()["max_queue_jobs"], 12)

        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Gachibowli",
            status="processing_restaurants",
            total_restaurants=20,
        )
        for i in range(20):
            RestaurantJob.objects.create(
                batch=batch,
                name=f"Manual Limit {i}",
                page_url=f"/hyd/ml-{i}/info",
                stage="pending",
            )

        # Reject invalid limit on API
        bad_resp = self.client.post(
            "/api/queues/config/",
            data='{"max_queue_jobs": 0}',
            content_type="application/json",
        )
        self.assertEqual(bad_resp.status_code, 400)

        # Beat 1-minute feeder respects PeriodicTask jobs_limit=12 when triggered with its kwargs
        feeder_res = run_fair_feeder.apply(kwargs=json.loads(feeder_pt.kwargs)).get()
        self.assertEqual(feeder_res["max_queue_jobs"], 12)
        self.assertEqual(feeder_res["feeder"]["fed_jobs"], 12)
        self.assertEqual(feeder_res["feeder"]["queued_in_redis"], 12)

        feeder_res_2 = run_fair_feeder.apply().get()
        self.assertEqual(feeder_res_2["max_queue_jobs"], 12)
        self.assertEqual(feeder_res_2["feeder"]["fed_jobs"], 0)

        # Superuser sets jobs_limit=2 on recover-failed-jobs-every-5-minutes & recovers only 2 of 3 failed jobs
        recover_change_url = f"/admin/django_celery_beat/periodictask/{recover_pt.pk}/change/"
        rec_save = self.client.post(
            recover_change_url,
            data={
                "name": recover_pt.name,
                "task": recover_pt.task,
                "jobs_limit": "2",
                "enabled": "on",
                "description": "",
                "interval": str(every_5m.pk),
                "crontab": "",
                "solar": "",
                "clocked": "",
                "start_time": "",
                "args": "[]",
                "kwargs": "{}",
                "headers": "{}",
            },
            follow=True,
        )
        self.assertEqual(rec_save.status_code, 200)
        recover_pt.refresh_from_db()
        self.assertEqual(json.loads(recover_pt.kwargs)["jobs_limit"], 2)

        for idx in range(4):
            RestaurantJob.objects.create(
                batch=batch,
                name=f"Failed Rec {idx}",
                page_url=f"/hyd/fail-rec-{idx}/info",
                stage="details_failed",
                retries_count=3,
            )
        # While global queue is at 12/12, bounded recovery requeues 0 jobs;
        # at 11/12 with jobs_limit=2, it requeues 1 job (reaching 12/12); after draining, it caps at jobs_limit=2.
        rec_full = recover_failed_restaurant_jobs.apply(kwargs=json.loads(recover_pt.kwargs)).get()
        self.assertEqual(rec_full["requeued_count"], 0)
        self.broker_conn.lpop("zomato")
        self.assertEqual(self.broker_conn.llen("zomato"), 11)
        rec_partial = recover_failed_restaurant_jobs.apply(kwargs=json.loads(recover_pt.kwargs)).get()
        self.assertEqual(rec_partial["requeued_count"], 1)
        self.assertEqual(self.broker_conn.llen("zomato"), 12)
        FairQueue.resolve_queue("zomato", broker_connection=self.broker_conn).empty()
        rec_res = recover_failed_restaurant_jobs.apply(kwargs=json.loads(recover_pt.kwargs)).get()
        self.assertEqual(rec_res["requeued_count"], 2)
        self.assertEqual(RestaurantJob.objects.filter(batch=batch, stage="details_failed").count(), 1)

        # Worker handles 'details_done' job by status (skips extract_restaurant_details, runs reviews only)
        resume_job = RestaurantJob.objects.create(
            batch=batch,
            restaurant_id=778899,
            name="Already Details Done",
            page_url="/hyd/ml-done/info",
            stage="details_done",
        )

        with patch("scraper_app.tasks.get_active_scraper", return_value=MagicMock()), \
             patch("scraper_app.views.restaurant_views.extract_restaurant_details") as mock_det, \
             patch("scraper_app.views.review_views.extract_restaurant_reviews", return_value=[]) as mock_rev:
            out = process_restaurant_task.apply(
                kwargs={
                    "batch_id": str(batch.requestid),
                    "job_record_id": resume_job.id,
                    "restaurant_url": resume_job.page_url,
                    "name": resume_job.name,
                    "city": batch.city,
                    "location": batch.location,
                }
            ).get()

        mock_det.assert_not_called()
        mock_rev.assert_called_once()
        self.assertEqual(out["status"], "success")
        resume_job.refresh_from_db()
        self.assertEqual(resume_job.stage, "completed")
        self.conn.delete("zomato:fair_feeder:max_jobs")
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)

    def test_09_ist_timezone_across_settings_admin_alerts_and_apis(self):
        """Django, Celery/Beat, Admin formatters, Slack alerts, and parser payloads all use IST (Asia/Kolkata)."""
        from datetime import datetime, timezone as py_timezone
        from django.conf import settings
        from django.contrib import admin
        from django.utils import timezone as dj_timezone
        from scraper_app.admin import ScrapeBatchAdmin
        from scraper_app.alerts import build_request_completed_payload
        from scraper_app.views.parser_views import build_delivery_document

        self.assertEqual(settings.TIME_ZONE, "Asia/Kolkata")
        self.assertTrue(settings.USE_TZ)
        self.assertEqual(settings.CELERY_TIMEZONE, "Asia/Kolkata")
        self.assertFalse(settings.CELERY_ENABLE_UTC)
        self.assertEqual(dj_timezone.get_current_timezone_name(), "Asia/Kolkata")

        # 2026-12-02 00:30:00 UTC == 2026-12-02 06:00:00 IST (+05:30)
        fixed_utc = datetime(2026, 12, 2, 0, 30, 0, tzinfo=py_timezone.utc)
        running_batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Gachibowli",
            status="processing_restaurants",
        )
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="queued",
            completed_jobs=1,
            total_restaurants=1,
        )
        ScrapeBatch.objects.filter(pk=batch.pk).update(created_at=fixed_utc, completed_at=fixed_utc)
        batch.refresh_from_db()

        batch_admin = ScrapeBatchAdmin(ScrapeBatch, admin.site)
        self.assertEqual(batch_admin.created_at_text(batch), "Dec 02, 06:00")
        self.assertEqual(batch_admin.completed_at_text(batch), "Dec 02, 06:00")

        self.client.force_login(self.user_a)
        status_resp = self.client.get(f"/api/scrape-status/{running_batch.requestid}/")
        self.assertEqual(status_resp.status_code, 200)
        data = status_resp.json()
        self.assertEqual(data["queued_batches"][0]["time_str"], "06:00:00")
        self.assertTrue(data["queued_batches"][0]["created_at"].endswith("+05:30"))

        batch_resp = self.client.get(f"/api/scrape-status/{batch.requestid}/")
        self.assertEqual(batch_resp.status_code, 200)
        self.assertTrue(batch_resp.json()["created_at"].endswith("+05:30"))
        self.assertTrue(batch_resp.json()["updated_at"].endswith("+05:30"))

        _, blocks, _ = build_request_completed_payload(batch, 100.0)
        completed_field = [f["text"] for f in blocks[1]["fields"] if "Completed At" in f["text"]][0]
        self.assertIn("IST", completed_field)

        doc = build_delivery_document(
            restaurant_id=101,
            detail_data={"name": "Test IST Place"},
            reviews_data={"reviews": []},
            city="Hyderabad",
            location="Madhapur",
        )
        self.assertTrue(doc["parsed_at"].endswith("+05:30"))

    def test_10_orphaned_pending_jobs_released_and_requeued_by_fair_feeder(self):
        """Stale `pending` rows missing from Redis `'zomato'` are released and re-queued by run_fair_feeder."""
        from datetime import timedelta
        from django.utils import timezone as dj_timezone
        from django_celery_beat.models import PeriodicTask

        self.conn.delete("zomato:fair_feeder:max_jobs")
        PeriodicTask.objects.all().delete()
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Jubilee Hills",
            status="processing_restaurants",
            total_restaurants=40,
        )
        # Simulate 40 orphaned pending jobs stuck with dead celery_task_id (>3 min old, Redis empty)
        stale_ts = dj_timezone.now() - timedelta(minutes=10)
        for idx in range(40):
            j = RestaurantJob.objects.create(
                batch=batch,
                name=f"Orphan {idx}",
                page_url=f"/hyd/orphan-{idx}/info",
                stage="pending",
                celery_task_id=f"dead-celery-id-{idx}",
            )
            RestaurantJob.objects.filter(pk=j.pk).update(updated_at=stale_ts)

        # Even though all 40 had non-empty celery_task_id, Redis 'zomato' is empty -> healed & fed!
        res = run_fair_feeder.apply().get()
        self.assertEqual(res["feeder"]["status"], "fed")
        self.assertGreaterEqual(res["feeder"]["fed_jobs"], 20)
        self.assertEqual(
            RestaurantJob.objects.filter(batch=batch, stage="pending", celery_task_id__startswith="dead-").count(),
            0,
        )
        self.assertGreaterEqual(
            RestaurantJob.objects.filter(batch=batch, stage="queued").exclude(celery_task_id="").count(),
            20,
        )
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)

    def test_10b_orphaned_started_pending_jobs_released_when_not_active_on_workers(self):
        """Stale `pending` rows stuck in Celery `STARTED` after worker loss are released when absent from active workers."""
        from datetime import timedelta
        from unittest.mock import MagicMock, patch
        from django.utils import timezone as dj_timezone
        from django_celery_beat.models import PeriodicTask

        self.conn.delete("zomato:fair_feeder:max_jobs")
        PeriodicTask.objects.all().delete()
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="processing_restaurants",
            total_restaurants=2,
        )
        stale_ts = dj_timezone.now() - timedelta(minutes=10)
        active_job = RestaurantJob.objects.create(
            batch=batch,
            name="Still Running",
            page_url="/hyd/still-running/info",
            stage="pending",
            celery_task_id="live-started-id",
        )
        dead_job = RestaurantJob.objects.create(
            batch=batch,
            name="Dead Worker Task",
            page_url="/hyd/dead-worker/info",
            stage="pending",
            celery_task_id="dead-started-id",
        )
        RestaurantJob.objects.filter(pk__in=[active_job.pk, dead_job.pk]).update(updated_at=stale_ts)

        fake_result_live = MagicMock(state="STARTED")
        fake_result_dead = MagicMock(state="STARTED")
        fake_inspect = MagicMock()
        fake_inspect.active.return_value = {"worker-restaurant-1@live": [{"id": "live-started-id"}]}

        def _fake_async_result(tid, app=None):
            return fake_result_live if tid == "live-started-id" else fake_result_dead

        with patch("celery.result.AsyncResult", side_effect=_fake_async_result), patch(
            "zomato_scraper.celery.app.control.inspect",
            return_value=fake_inspect,
        ):
            res = run_fair_feeder.apply().get()

        self.assertEqual(res["feeder"]["status"], "fed")
        self.assertEqual(res["feeder"]["fed_jobs"], 1)
        active_job.refresh_from_db()
        dead_job.refresh_from_db()
        self.assertEqual(active_job.celery_task_id, "live-started-id")
        self.assertEqual(dead_job.stage, "queued")
        self.assertNotEqual(dead_job.celery_task_id, "dead-started-id")
        self.assertNotEqual(dead_job.celery_task_id, "")
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)

    def test_11_internal_worker_endpoints_auth_and_execution(self):
        """
        Internal worker endpoints reject missing/invalid X-Worker-Secret (403),
        execute backend logic with valid secret (200), and return 503 when retry is requested.
        """
        from unittest.mock import patch
        from rest_framework.test import APIClient

        api_client = APIClient()
        secret = "test-strong-worker-secret-abc123"
        with self.settings(WORKER_INTERNAL_SECRET=secret):
            endpoints = [
                "/api/internal/worker/extract-urls/",
                "/api/internal/worker/process-restaurant/",
                "/api/internal/worker/run-fair-feeder/",
                "/api/internal/worker/recover-failed/",
            ]
            for ep in endpoints:
                resp_no_hdr = api_client.post(ep, data={}, format="json")
                self.assertEqual(resp_no_hdr.status_code, 403, f"{ep} should reject missing secret")
                resp_bad_hdr = api_client.post(ep, data={}, format="json", HTTP_X_WORKER_SECRET="wrong-secret")
                self.assertEqual(resp_bad_hdr.status_code, 403, f"{ep} should reject invalid secret")

            with patch("scraper_app.views.internal_worker_views.run_extract_urls_logic", return_value={"status": "completed", "batch_id": "b1"}) as m_ext:
                r = api_client.post(
                    "/api/internal/worker/extract-urls/",
                    data={"batch_id": "b1", "city": "Hyderabad", "task_id": "t1", "retries": 0, "max_retries": 3},
                    format="json",
                    HTTP_X_WORKER_SECRET=secret,
                )
                self.assertEqual(r.status_code, 200)
                self.assertEqual(r.json()["status"], "completed")
                m_ext.assert_called_once()

            with patch("scraper_app.views.internal_worker_views.run_process_restaurant_logic", return_value={"status": "retry", "countdown": 4, "error": "429"}):
                r = api_client.post(
                    "/api/internal/worker/process-restaurant/",
                    data={"batch_id": "b1", "job_record_id": 10, "retries": 1, "max_retries": 3},
                    format="json",
                    HTTP_X_WORKER_SECRET=secret,
                )
                self.assertEqual(r.status_code, 503)
                self.assertEqual(r.json()["countdown"], 4)

            with patch("scraper_app.views.internal_worker_views.run_fair_feeder_logic", return_value={"feeder": {"status": "fed", "fed_jobs": 5}}) as m_feed:
                r = api_client.post(
                    "/api/internal/worker/run-fair-feeder/",
                    data={"jobs_limit": 20},
                    format="json",
                    HTTP_X_WORKER_SECRET=secret,
                )
                self.assertEqual(r.status_code, 200)
                m_feed.assert_called_once_with(jobs_limit=20)

            with patch("scraper_app.views.internal_worker_views.run_recover_failed_logic", return_value={"recovered": 2}) as m_rec:
                r = api_client.post(
                    "/api/internal/worker/recover-failed/",
                    data={"jobs_limit": 10},
                    format="json",
                    HTTP_X_WORKER_SECRET=secret,
                )
                self.assertEqual(r.status_code, 200)
                m_rec.assert_called_once_with(jobs_limit=10)

    def test_12_parallel_url_extraction_uses_processing_restaurants_and_feeds_via_beat(self):
        """
        While URL extraction is running across pages, batch.status immediately uses
        'processing_restaurants' (never 'extracting_urls'), Celery Beat run_fair_feeder
        pushes newly inserted DB jobs into 'zomato' in parallel, and extraction_task_id
        prevents premature batch completion until extraction finishes.
        """
        from unittest.mock import MagicMock, patch
        from scraper_app.tasks import run_extract_urls_logic, run_fair_feeder_logic
        from scraper_app.views.url_extraction_views import _scrape_location_coordinates

        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="queued",
        )

        mid_extraction_statuses = []
        feeder_runs_during_extract = []

        def _fake_scrape_coords(**kwargs):
            # Batch must already be in 'processing_restaurants' (not 'extracting_urls')
            batch.refresh_from_db()
            mid_extraction_statuses.append(batch.status)

            # Simulate Page 1 discovering 2 restaurants into DB while Page 2 is still pending
            for i in range(1, 3):
                RestaurantJob.objects.create(
                    batch=batch,
                    restaurant_id=9100 + i,
                    name=f"Parallel Rest {i}",
                    page_url=f"/hyd/parallel-{i}/info",
                    stage="pending",
                )
            batch.total_restaurants = 2
            batch.save(update_fields=["total_restaurants", "updated_at"])

            # Celery Beat ticks mid-extraction: MUST feed these 2 jobs into 'zomato'
            feed_mid = run_fair_feeder_logic(jobs_limit=40)
            feeder_runs_during_extract.append(feed_mid)

            # Even if Page 1 jobs complete before extraction finishes, batch MUST remain 'processing_restaurants'
            RestaurantJob.objects.filter(batch=batch).update(stage="completed")
            feed_mid_done = run_fair_feeder_logic(jobs_limit=40)
            feeder_runs_during_extract.append(feed_mid_done)
            batch.refresh_from_db()
            self.assertEqual(batch.status, "processing_restaurants")
            self.assertEqual(feed_mid_done["finalized_batches"], [])

            return 2

        fake_scraper = MagicMock()
        fake_scraper.resolve_location.return_value = {
            "city_id": "6",
            "entity_id": "6",
            "latitude": 17.448,
            "longitude": 78.391,
        }

        with patch("scraper_app.views.url_extraction_views.get_active_scraper", return_value=fake_scraper), patch(
            "scraper_app.views.url_extraction_views.fetch_city_html_fallback", return_value=[]
        ), patch("scraper_app.views.url_extraction_views._scrape_location_coordinates", side_effect=_fake_scrape_coords):
            res = run_extract_urls_logic(
                batch_id=str(batch.requestid),
                city="Hyderabad",
                locations_list=[{"entity_title": "Madhapur", "latitude": 17.448, "longitude": 78.391}],
                task_id="ext-parallel-1",
            )

        self.assertEqual(mid_extraction_statuses, ["processing_restaurants"])
        self.assertEqual(feeder_runs_during_extract[0]["feeder"]["fed_jobs"], 2)
        self.assertEqual(res["total_urls"], 2)
        self.assertIsNone(res["dispatch"])

        # Now extraction has finished (extraction_task_id cleared) and all jobs are completed -> Beat finalizes batch
        batch.refresh_from_db()
        self.assertEqual(batch.extraction_task_id, "")
        final_feed = run_fair_feeder_logic(jobs_limit=40)
        self.assertIn(str(batch.requestid), final_feed["finalized_batches"])
        batch.refresh_from_db()
        self.assertEqual(batch.status, "completed")
        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)

    def test_13_coderabbit_bugfix_regressions(self):
        """Regression tests covering reparse, all-locations substring, reviews retry checkpoint, redelivery & recovery guards."""
        from unittest.mock import MagicMock, patch
        from rest_framework.test import APIClient
        from scraper_app.tasks import run_process_restaurant_logic
        from scraper_app.views.base_task_views import RestaurantPipelineOrchestrator
        from scraper_app.views.parser_views import reparse_delivery_data_for_request
        from scraper_app.views.producer_views import complete_or_terminate_batch_and_advance
        from scraper_app.views.restaurant_views import extract_restaurant_details
        from scraper_app.views.url_extraction_views import _is_all_locations_value

        # 1. Locality substring guard ("Challaghatta" must NOT match "all")
        self.assertFalse(_is_all_locations_value("Challaghatta", "Bengaluru"))
        self.assertFalse(_is_all_locations_value("Malleshwaram", "Bengaluru"))
        self.assertTrue(_is_all_locations_value("All Locations", "Bengaluru"))
        self.assertTrue(_is_all_locations_value("All Locations in Bengaluru", "Bengaluru"))
        self.assertTrue(_is_all_locations_value({"entity_type": "all", "entity_title": "All Locations"}, "Bengaluru"))

        # 2. Reparse uses requestid_id (no FieldError) & skips records lacking raw details
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="processing_restaurants",
            total_restaurants=2,
            extraction_task_id="ext-still-running",
        )
        rec_with_raw = RestaurantRecord.objects.create(
            requestid=batch,
            restaurant_id=7001,
            name="Valid Cafe",
            city="Hyderabad",
            location="Madhapur",
            pageurl="/hyd/valid-cafe/info",
            raw_data={"restaurant_details": {"page_data": {"sections": {"SECTION_BASIC_INFO": {"name": "Valid Cafe", "res_id": 7001}, "SECTION_RES_CONTACT": {"address": "Road 1"}}}}},
            delivery_document={},
        )
        rec_without_raw = RestaurantRecord.objects.create(
            requestid=batch,
            restaurant_id=7002,
            name="Keep Doc",
            city="Hyderabad",
            location="Madhapur",
            pageurl="/hyd/keep-doc/info",
            raw_data={"error": "no raw"},
            delivery_document={"name": "Keep Doc", "address": "Saved Address"},
        )
        reparsed = reparse_delivery_data_for_request(request_id=str(batch.requestid))
        self.assertEqual(reparsed, 1)
        rec_with_raw.refresh_from_db()
        rec_without_raw.refresh_from_db()
        self.assertEqual(rec_with_raw.delivery_document.get("address"), "Road 1")
        self.assertEqual(rec_without_raw.delivery_document.get("address"), "Saved Address")

        # 3. Details checkpointed before reviews fails -> resume_stage='reviews_failed' preserves details
        job = RestaurantJob.objects.create(
            batch=batch,
            restaurant_id=7003,
            name="Checkpoint Grill",
            page_url="/hyd/checkpoint-grill/info",
            stage="pending",
        )
        detail_payload = {"page_data": {"sections": {"SECTION_BASIC_INFO": {"name": "Checkpoint Grill", "res_id": 7003}, "SECTION_RES_CONTACT": {"address": "99 Cyber Towers"}}}}
        orch = RestaurantPipelineOrchestrator(scraper_factory=lambda: MagicMock())
        with patch("scraper_app.views.restaurant_views.extract_restaurant_details", return_value=(detail_payload, 7003, "Checkpoint Grill")), patch(
            "scraper_app.views.review_views.extract_restaurant_reviews", side_effect=RuntimeError("temp review err")
        ):
            with self.assertRaises(RuntimeError):
                orch.execute(batch_id=str(batch.requestid), job_record_id=job.id, restaurant_url=job.page_url, city="Hyderabad", location="Madhapur")

        with patch("scraper_app.views.restaurant_views.extract_restaurant_details") as m_det, patch(
            "scraper_app.views.review_views.extract_restaurant_reviews", return_value=[]
        ):
            res_resume = orch.execute(
                batch_id=str(batch.requestid),
                job_record_id=job.id,
                restaurant_url=job.page_url,
                city="Hyderabad",
                location="Madhapur",
                resume_stage="reviews_failed",
            )
            self.assertEqual(res_resume["status"], "success")
            m_det.assert_not_called()
        saved_cp = RestaurantRecord.objects.get(requestid=batch, pageurl=job.page_url)
        self.assertEqual(saved_cp.address, "99 Cyber Towers")

        # 4. Redelivery on already-completed job returns deduplicated without re-scraping
        dedup_res = run_process_restaurant_logic(batch_id=str(batch.requestid), job_record_id=job.id, restaurant_url=job.page_url)
        self.assertTrue(dedup_res.get("deduplicated"))

        # 5. ReviewTaskExecuteAPIView does not mutate completed job to processing_reviews
        api_client = APIClient()
        api_client.force_authenticate(user=self.user_a)
        with patch("scraper_app.views.base_task_views.get_active_scraper", return_value=MagicMock()), \
             patch("scraper_app.views.review_views.extract_restaurant_reviews", return_value=[]):
            probe_resp = api_client.post(f"/api/tasks/reviews/{job.id}/")
            self.assertEqual(probe_resp.status_code, 200)
        job.refresh_from_db()
        self.assertEqual(job.stage, "completed")

        # 6. Final failure while extraction_task_id is active must NOT finalize batch; stale zomato_failed marker must NOT kill pending retry
        job_pending_retry = RestaurantJob.objects.create(
            batch=batch,
            name="Pending Retry",
            page_url="/hyd/pending-retry/info",
            stage="pending",
            secondary_attempt_done=True,
        )
        self.broker_conn.rpush("zomato_failed", f'{{"job_record_id": {job_pending_retry.id}, "batch_id": "{batch.requestid}"}}')
        handler = FailedJobsHandler(queues=["zomato"])
        handler.process_failed_jobs(batch_id=str(batch.requestid))
        job_pending_retry.refresh_from_db()
        self.assertEqual(job_pending_retry.stage, "pending")

        job_perm = RestaurantJob.objects.create(batch=batch, name="Perm Fail", page_url="/hyd/perm-fail/info", stage="details_failed")
        batch.total_restaurants = 2
        batch.save(update_fields=["total_restaurants"])
        handler.handle_final_failure_record(job_perm, error="fail")
        batch.refresh_from_db()
        self.assertEqual(batch.status, "processing_restaurants")  # still active because extraction_task_id != ""

        # 7. Non-dict JSON list from Zomato API falls through instead of crashing .get()
        mock_scraper = MagicMock()
        list_resp = MagicMock()
        list_resp.status_code = 200
        list_resp.json.return_value = ["unexpected-list"]
        mock_scraper.session.get.return_value = list_resp
        mock_scraper.ensure_csrf_token.return_value = "csrf"
        details_out, _, _ = extract_restaurant_details("/hyd/bad-shape/info", scraper=mock_scraper, max_retries=1)
        self.assertIsNone(details_out)

        # 8. complete_or_terminate_batch_and_advance cannot overwrite 'terminated' with 'completed'
        batch.status = "terminated"
        batch.save(update_fields=["status"])
        self.assertIsNone(complete_or_terminate_batch_and_advance(batch, status="completed"))
        batch.refresh_from_db()
        self.assertEqual(batch.status, "terminated")

    def test_14_coderabbit_round2_hardening(self):
        """Verifies Round 2 atomicity, auth, mid-retry exclusion, empty-batch advance, and record status."""
        from django.contrib import admin as django_admin
        from django.contrib.messages import WARNING
        from django.test import RequestFactory
        from rest_framework.test import APIClient
        from scraper_app.admin import ScrapeBatchAdmin
        from scraper_app.tasks import run_process_restaurant_logic
        from scraper_app.views.producer_views import complete_or_terminate_batch_and_advance

        # 1. Batchless FailedJobsRequeueAPIView requires staff (403 for non-staff)
        api_client = APIClient()
        api_client.force_authenticate(user=self.user_a)
        resp_forbidden = api_client.post("/api/failed-jobs/requeue/")
        self.assertEqual(resp_forbidden.status_code, 403)

        # 2. Failed-jobs recovery excludes mid-cycle retries (0 < retries_count < MAX_JOB_RETRIES)
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="processing_restaurants",
            total_restaurants=2,
        )
        mid_retry = RestaurantJob.objects.create(
            batch=batch,
            name="Mid Retry",
            page_url="/hyd/mid-retry/info",
            stage="details_failed",
            retries_count=1,
        )
        handler = FailedJobsHandler(queues=["zomato"])
        batch_rec_res = handler.process_failed_jobs_for_batch(batch_id=str(batch.requestid))
        self.assertEqual(batch_rec_res["status"], "pending_recovery")
        self.assertEqual(batch_rec_res["requeued_count"], 0)
        mid_retry.refresh_from_db()
        self.assertEqual(mid_retry.stage, "details_failed")
        self.assertFalse(mid_retry.secondary_attempt_done)

        # 3. Empty batch push_urls_to_queue completes and advances user's next queued batch
        empty_batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Jubilee Hills",
            status="processing_restaurants",
            total_restaurants=0,
        )
        queued_next = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Gachibowli",
            status="queued",
        )
        with patch("scraper_app.tasks.extract_urls_task.apply_async") as mock_ext_apply:
            mock_ext_apply.return_value.id = "ext-next-task-id"
            push_res = push_urls_to_queue(str(empty_batch.requestid), batch_id=str(empty_batch.requestid), user_id=self.user_a.id)
        self.assertEqual(push_res["status"], "completed")
        empty_batch.refresh_from_db()
        queued_next.refresh_from_db()
        self.assertEqual(empty_batch.status, "completed")
        self.assertEqual(queued_next.status, "processing_restaurants")

        # 4. Final upsert sets RestaurantRecord.status='completed' (replacing 'details_done')
        done_job = RestaurantJob.objects.create(
            batch=batch,
            restaurant_id=556677,
            name="Status Check Cafe",
            page_url="/hyd/status-check-cafe/info",
            stage="pending",
        )
        RestaurantRecord.objects.create(
            requestid=batch,
            restaurant_id=556677,
            name="Status Check Cafe",
            pageurl="/hyd/status-check-cafe/info",
            status="details_done",
            raw_data={"restaurant_details": {"name": "Status Check Cafe", "res_id": 556677}},
        )
        with patch("scraper_app.tasks.get_active_scraper", return_value=MagicMock()), \
             patch("scraper_app.views.review_views.extract_restaurant_reviews", return_value=[]):
            ok_res = run_process_restaurant_logic(
                batch_id=str(batch.requestid),
                job_record_id=done_job.id,
                restaurant_url=done_job.page_url,
                name=done_job.name,
                city=batch.city,
                location=batch.location,
                resume_stage="details_done",
            )
        self.assertEqual(ok_res["status"], "success")
        rec_after = RestaurantRecord.objects.get(requestid=batch, pageurl=done_job.page_url)
        self.assertEqual(rec_after.status, "completed")

        # 5. Admin action warns when recovery lock is busy
        from django_celery_beat.models import PeriodicTask
        from scraper_app.admin import ZomatoPeriodicTaskAdmin

        admin_inst = ZomatoPeriodicTaskAdmin(PeriodicTask, django_admin.site)
        req = RequestFactory().post("/admin/django_celery_beat/periodictask/")
        req.user = User.objects.create_superuser(username="adm_r2", email="r2@test.com", password="p")
        with patch("scraper_app.views.failed_jobs_views.FailedJobsHandler.process_failed_jobs", return_value={"status": "busy", "requeued_count": 0, "fallback_saved_count": 0}), \
             patch.object(admin_inst, "message_user") as mock_msg:
            admin_inst.recover_failed_now(req, PeriodicTask.objects.none())
        self.assertEqual(mock_msg.call_args.args[2], WARNING)

        # 6. Extraction terminal failure transition cannot overwrite already-terminated batch
        batch.status = "terminated"
        batch.save(update_fields=["status"])
        self.assertIsNone(complete_or_terminate_batch_and_advance(batch, status="failed", error_message="boom"))
        batch.refresh_from_db()
        self.assertEqual(batch.status, "terminated")

    def test_15_coderabbit_round3_hardening(self):
        """Verifies Round 3 fixes: superseded retry guard, processing_reviews resume, completed terminate 409, extract 404, query ?db=."""
        from rest_framework.test import APIClient
        from scraper_app.tasks import run_process_restaurant_logic
        from zomato_scraper.test_runner import _parse_redis_url_target

        # 1a. Mid-execution ownership loss skips calling retry_callback
        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Gachibowli",
            status="processing_restaurants",
            total_restaurants=2,
        )
        sup_job = RestaurantJob.objects.create(
            batch=batch,
            name="Superseded Bistro",
            page_url="/hyd/superseded-bistro/info",
            stage="processing_details",
            celery_task_id="stale-task-id",
        )
        mock_retry_cb = MagicMock()
        with patch("scraper_app.tasks.get_active_scraper", return_value=MagicMock()), \
             patch(
                 "scraper_app.views.base_task_views.RestaurantPipelineOrchestrator.execute",
                 side_effect=lambda *args, **kwargs: (
                     RestaurantJob.objects.filter(id=sup_job.id).update(celery_task_id="newer-task-id"),
                     {"status": "failed"},
                 )[1],
             ):
            sup_res = run_process_restaurant_logic(
                batch_id=str(batch.requestid),
                job_record_id=sup_job.id,
                restaurant_url=sup_job.page_url,
                task_id="stale-task-id",
                current_retry=0,
                max_retries=3,
                retry_callback=mock_retry_cb,
            )
        self.assertEqual(sup_res["status"], "superseded")
        mock_retry_cb.assert_not_called()

        # 1b. Stale-at-entry delivery cannot take ownership from newer-task-id
        stale_entry_job = RestaurantJob.objects.create(
            batch=batch,
            name="Stale Entry Cafe",
            page_url="/hyd/stale-entry-cafe/info",
            stage="processing_details",
            celery_task_id="newer-task-id",
        )
        with patch("scraper_app.views.base_task_views.RestaurantPipelineOrchestrator.execute") as mock_exec:
            stale_entry_res = run_process_restaurant_logic(
                batch_id=str(batch.requestid),
                job_record_id=stale_entry_job.id,
                restaurant_url=stale_entry_job.page_url,
                task_id="stale-task-id",
                current_retry=0,
                max_retries=3,
            )
        self.assertEqual(stale_entry_res["status"], "superseded")
        mock_exec.assert_not_called()
        stale_entry_job.refresh_from_db()
        self.assertEqual(stale_entry_job.celery_task_id, "newer-task-id")

        # 2. processing_reviews stage resumes reviews without refetching details when cached
        rev_job = RestaurantJob.objects.create(
            batch=batch,
            restaurant_id=445566,
            name="Resume Reviews Grill",
            page_url="/hyd/resume-reviews-grill/info",
            stage="processing_reviews",
        )
        RestaurantRecord.objects.create(
            requestid=batch,
            restaurant_id=445566,
            name="Resume Reviews Grill",
            pageurl=rev_job.page_url,
            status="details_done",
            raw_data={"restaurant_details": {"name": "Resume Reviews Grill", "res_id": 445566}},
        )
        with patch("scraper_app.tasks.get_active_scraper", return_value=MagicMock()), \
             patch("scraper_app.views.restaurant_views.extract_restaurant_details") as mock_det, \
             patch("scraper_app.views.review_views.extract_restaurant_reviews", return_value=[]):
            rev_out = run_process_restaurant_logic(
                batch_id=str(batch.requestid),
                job_record_id=rev_job.id,
                restaurant_url=rev_job.page_url,
                name=rev_job.name,
                city=batch.city,
                location=batch.location,
            )
        self.assertEqual(rev_out["status"], "success")
        mock_det.assert_not_called()

        # 3. TerminateBatchAPIView rejects terminating an already-completed batch (409) without clobbering status
        completed_batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Hitech City",
            status="completed",
            total_restaurants=1,
            completed_jobs=1,
            progress=100,
        )
        api_client = APIClient()
        api_client.force_authenticate(user=self.user_a)
        term_resp = api_client.post(f"/api/terminate-batch/{completed_batch.batch_id}/")
        self.assertEqual(term_resp.status_code, 409)
        completed_batch.refresh_from_db()
        self.assertEqual(completed_batch.status, "completed")

        # 4. ExtractUrlsAPIView returns 404 when explicit request_id does not exist
        ext_resp = api_client.post(
            "/api/extract-urls/",
            data={"request_id": "00000000-0000-0000-0000-000000000999", "city": "Hyderabad"},
            format="json",
        )
        self.assertEqual(ext_resp.status_code, 404)

        # 5. Queued batch with total_restaurants=0 is not reported as completed by process_failed_jobs_for_batch
        q_empty = ScrapeBatch.objects.create(user=self.user_a, city="Hyderabad", location="Miyapur", status="queued", total_restaurants=0)
        q_rec = FailedJobsHandler(queues=["zomato"]).process_failed_jobs_for_batch(batch_id=str(q_empty.requestid))
        self.assertEqual(q_rec["status"], "pending_recovery")

        # 6. test_runner parses Redis ?db= query parameter precedence over path
        self.assertEqual(_parse_redis_url_target("redis://127.0.0.1:6379/2?db=3")[:3], ("127.0.0.1", 6379, 3))

    def test_16_coderabbit_round4_hardening(self):
        """Verifies Round 4 fixes: secondary processing_reviews resume, terminated startup guard, city fallback scope, terminate advance isolation, stale reservation recovery."""
        from django.utils import timezone as dj_tz
        from rest_framework.test import APIClient
        from scraper_app.tasks import run_process_restaurant_logic
        from scraper_app.views.producer_views import reconcile_stale_extraction_reservations
        from scraper_app.views.url_extraction_views import _execute_user_url_extraction

        batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Madhapur",
            status="processing_restaurants",
            total_restaurants=2,
        )

        # 1. processing_reviews overrides stale resume_stage='details_failed' when cached payload exists
        rev_job = RestaurantJob.objects.create(
            batch=batch,
            restaurant_id=889900,
            name="Retry Checkpoint Place",
            page_url="/hyd/retry-checkpoint-place/info",
            stage="processing_reviews",
            secondary_attempt_done=True,
            celery_task_id="task-rev-1",
        )
        RestaurantRecord.objects.create(
            requestid=batch,
            restaurant_id=889900,
            name="Retry Checkpoint Place",
            pageurl=rev_job.page_url,
            status="details_done",
            raw_data={"restaurant_details": {"name": "Retry Checkpoint Place", "res_id": 889900}},
        )
        with patch("scraper_app.tasks.get_active_scraper", return_value=MagicMock()), \
             patch("scraper_app.views.restaurant_views.extract_restaurant_details") as mock_det, \
             patch("scraper_app.views.review_views.extract_restaurant_reviews", return_value=[]):
            res = run_process_restaurant_logic(
                batch_id=str(batch.requestid),
                job_record_id=rev_job.id,
                restaurant_url=rev_job.page_url,
                name=rev_job.name,
                city=batch.city,
                location=batch.location,
                resume_stage="details_failed",
                task_id="task-rev-1",
            )
        self.assertEqual(res["status"], "success")
        mock_det.assert_not_called()

        # 2. TerminateBatchAPIView commits termination cleanly even if advance_next_queued_batch raises
        api_client = APIClient()
        api_client.force_authenticate(user=self.user_a)
        term_batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Kondapur",
            status="processing_restaurants",
        )
        with patch("scraper_app.views.batch_lifecycle_views.advance_next_queued_batch", side_effect=RuntimeError("adv fail")):
            t_resp = api_client.post(f"/api/terminate-batch/{term_batch.batch_id}/")
        self.assertEqual(t_resp.status_code, 200)
        term_batch.refresh_from_db()
        self.assertEqual(term_batch.status, "terminated")

        # 3. _execute_user_url_extraction never reopens an already-terminated batch
        ext_res = _execute_user_url_extraction(
            batch_id=str(term_batch.requestid),
            city=term_batch.city,
            locations_list=[],
            location_raw="Kondapur",
            location_title="Kondapur",
        )
        self.assertEqual(ext_res["status"], "terminated")
        term_batch.refresh_from_db()
        self.assertEqual(term_batch.status, "terminated")
        self.assertEqual(term_batch.extraction_task_id, "")

        # 4. City HTML empty fallback does NOT suppress a failed locality upstream error
        loc_fail_batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Gachibowli",
            status="processing_restaurants",
        )
        mock_scraper = MagicMock()
        mock_scraper.resolve_location.return_value = {"latitude": 17.44, "longitude": 78.34}
        api_503 = MagicMock(status_code=503)
        api_empty_html = MagicMock(
            status_code=200,
            text='<script>window.__PRELOADED_STATE__ = {"pages": {"current": {"sections": {"SECTION_SEARCH_RESULT": []}}}};</script>',
        )
        mock_scraper.session.post.return_value = api_503
        mock_scraper.session.get.return_value = api_empty_html
        with patch("scraper_app.views.url_extraction_views.get_active_scraper", return_value=mock_scraper), \
             patch("scraper_app.views.url_extraction_views.fetch_city_html_fallback", return_value=[]):
            with self.assertRaises(RuntimeError):
                _execute_user_url_extraction(
                    batch_id=str(loc_fail_batch.requestid),
                    city="Hyderabad",
                    locations_list=[{"entity_title": "Gachibowli", "entity_type": "subzone", "latitude": 17.44, "longitude": 78.34}],
                    location_raw="Gachibowli",
                    location_title="Gachibowli",
                    mark_failed_on_error=False,
                )

        # 5. Stale extraction reservation without queued/active task is released back to 'queued'
        stuck_batch = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Banjara Hills",
            status="processing_restaurants",
            extraction_task_id="missing-ext-task-uuid",
            total_restaurants=0,
        )
        ScrapeBatch.objects.filter(pk=stuck_batch.pk).update(
            updated_at=dj_tz.now() - dj_tz.timedelta(seconds=300)
        )
        released = reconcile_stale_extraction_reservations(grace_seconds=60)
        self.assertGreaterEqual(released, 1)
        stuck_batch.refresh_from_db()
        self.assertEqual(stuck_batch.status, "queued")
        self.assertEqual(stuck_batch.extraction_task_id, "")
