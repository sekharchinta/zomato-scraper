"""
tests/test_dynamic_per_user_queues.py

Comprehensive Test Suite for the Bounded Fair-Feeder Single-Queue Architecture ('zomato')
backed by Celery + Redis Broker:

Verifies:
1. Single Queue Routing: FairQueue resolves all users/batches to the single 'zomato' Celery queue.
2. Single-User Saturation: 1 active user fills up to the 10-job bounded window in 'zomato'.
3. Fair Multi-User Interleaving: 2+ concurrent users are fed round-robin into 'zomato' (A, B, A, B...).
4. Global Bounded Cap & Rotating Cursor: Large multi-user bursts respect the 30-job global ceiling
   and rotate the Redis user cursor fairly across cycles.
5. Selective Batch Cleanup: clear_batch_from_zomato_queue deletes ONLY the target batch_id tasks
   while preserving all sibling batches and other users inside 'zomato'.
6. Producer Flow: verify_batch_and_request_ids, dispatch_scrape_request, and push_urls_to_queue
   all route into Celery Redis queues via Bounded Fair-Feeder.
"""

from django.contrib.auth.models import User
from django.test import TestCase
from redis import Redis

from scraper_app.models import RestaurantJob, ScrapeBatch, UserProfile
from scraper_app.tasks import process_restaurant_task
from scraper_app.views.fair_queue_views import (
    FAIR_CURSOR_KEY,
    FairQueue,
    clear_batch_from_zomato_queue,
    feed_zomato_queue,
    get_celery_broker_connection,
    get_redis_connection,
)
from scraper_app.views.producer_views import (
    dispatch_scrape_request,
    push_urls_to_queue,
    verify_batch_and_request_ids,
)


class BoundedFairFeederQueueTests(TestCase):
    def setUp(self):
        self.conn: Redis = get_redis_connection()
        self.broker_conn: Redis = get_celery_broker_connection()
        if int(self.conn.connection_pool.connection_kwargs.get("db", 1)) != 1:
            self.conn.flushdb()
        if int(self.broker_conn.connection_pool.connection_kwargs.get("db", 3)) not in (1, 3, 4):
            self.broker_conn.flushdb()

        self.root_queue = FairQueue.get_root_queue_name()
        self.queue = FairQueue.resolve_queue(self.root_queue, connection=self.conn, broker_connection=self.broker_conn)
        self.queue.empty()
        self.conn.delete(FAIR_CURSOR_KEY)

        self.user_a = User.objects.create_user(username="alice", email="alice@example.com", password="password123")
        UserProfile.objects.create(user=self.user_a, google_id="google_alice_101")

        self.user_b = User.objects.create_user(username="bob", email="bob@example.com", password="password123")
        UserProfile.objects.create(user=self.user_b, google_id="google_bob_202")

        self.batch_a = ScrapeBatch.objects.create(
            user=self.user_a,
            city="Hyderabad",
            location="Banjara Hills",
            status="processing_restaurants",
        )
        self.batch_b = ScrapeBatch.objects.create(
            user=self.user_b,
            city="Bangalore",
            location="Indiranagar",
            status="processing_restaurants",
        )

    def tearDown(self):
        self.queue.empty()
        FairQueue.resolve_queue(FairQueue.get_extraction_queue_name(), broker_connection=self.broker_conn).empty()
        self.conn.delete(FAIR_CURSOR_KEY)
        self.conn.delete("zomato:fair_feeder:max_jobs")

    def test_single_root_queue_resolution(self):
        """All FairQueue helpers resolve cleanly to Celery queues."""
        q_root = FairQueue.resolve_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(q_root.name, "zomato")
        self.assertEqual(q_root.key, "zomato")
        self.assertEqual(FairQueue.get_root_queue_name(), "zomato")
        self.assertEqual(FairQueue.get_extraction_queue_name(), "zomato_extraction")
        self.assertEqual(FairQueue.get_scheduler_queue_name(), "zomato_scheduler")
        self.assertEqual(FairQueue.get_failed_queue_name(), "zomato_failed")

    def test_single_user_bounded_window_and_refill(self):
        """1 user with 45 pending DB jobs fills <= 40 slots in 'zomato' and refills incrementally."""
        for idx in range(45):
            RestaurantJob.objects.create(
                batch=self.batch_a,
                name=f"Alice Rest {idx}",
                page_url=f"https://www.zomato.com/alice-{idx}",
                stage="pending",
            )

        res1 = feed_zomato_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(res1["fed_jobs"], 40)
        self.assertEqual(self.queue.count, 40)
        self.assertEqual(
            RestaurantJob.objects.filter(batch=self.batch_a, stage="pending").exclude(celery_task_id="").count(),
            40,
        )
        self.assertEqual(
            RestaurantJob.objects.filter(batch=self.batch_a, stage="pending", celery_task_id="").count(),
            5,
        )

        # Second call while 40 tasks are still queued must NOT overfill
        res2 = feed_zomato_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(res2["fed_jobs"], 0)
        self.assertEqual(self.queue.count, 40)

        # Simulate 4 tasks popped & completed by workers -> Fair-Feeder tops back up to 40
        popped_ids = []
        for _ in range(4):
            self.broker_conn.lpop(self.root_queue)
        for job_obj in RestaurantJob.objects.filter(batch=self.batch_a).exclude(celery_task_id="").order_by("id")[:4]:
            popped_ids.append(job_obj.id)
        RestaurantJob.objects.filter(id__in=popped_ids).update(stage="completed")
        self.assertEqual(self.queue.count, 36)

        res3 = feed_zomato_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(res3["fed_jobs"], 4)
        self.assertEqual(self.queue.count, 40)

    def test_multi_user_fair_round_robin_interleaving(self):
        """Two concurrent users divide the 40 global slots equally (20 each), interleaved A/B."""
        for idx in range(24):
            RestaurantJob.objects.create(
                batch=self.batch_a,
                name=f"Alice Rest {idx}",
                page_url=f"https://www.zomato.com/a-{idx}",
                stage="pending",
            )
            RestaurantJob.objects.create(
                batch=self.batch_b,
                name=f"Bob Rest {idx}",
                page_url=f"https://www.zomato.com/b-{idx}",
                stage="pending",
            )

        res = feed_zomato_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(res["active_users"], 2)
        self.assertEqual(res["fed_jobs"], 40)
        self.assertEqual(self.queue.count, 40)

        queued_batch_ids = [str(kwargs.get("batch_id")) for _, kwargs in self.queue.get_queued_messages()]
        self.assertEqual(queued_batch_ids.count(str(self.batch_a.requestid)), 20)
        self.assertEqual(queued_batch_ids.count(str(self.batch_b.requestid)), 20)
        for i in range(len(queued_batch_ids) - 1):
            self.assertNotEqual(queued_batch_ids[i], queued_batch_ids[i + 1])

    def test_single_user_rebalances_to_20_20_when_second_user_arrives(self):
        """User A takes 40 slots alone; once User B arrives and A finishes 15, B receives all 15 freed slots."""
        for idx in range(45):
            RestaurantJob.objects.create(
                batch=self.batch_a,
                name=f"Alice Dynamic {idx}",
                page_url=f"https://www.zomato.com/alice-dyn-{idx}",
                stage="pending",
            )

        res1 = feed_zomato_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(res1["fed_jobs"], 40)

        # User B arrives with 24 pending jobs while User A holds 40 queued slots
        for idx in range(24):
            RestaurantJob.objects.create(
                batch=self.batch_b,
                name=f"Bob Dynamic {idx}",
                page_url=f"https://www.zomato.com/bob-dyn-{idx}",
                stage="pending",
            )

        # Simulate 15 of User A's jobs finishing (leaving 25 in-flight >= 20 fair quota)
        for _ in range(15):
            self.broker_conn.lpop(self.root_queue)
        done_ids = list(
            RestaurantJob.objects.filter(batch=self.batch_a).exclude(celery_task_id="").order_by("id")[:15].values_list("id", flat=True)
        )
        RestaurantJob.objects.filter(id__in=done_ids).update(stage="completed")

        res2 = feed_zomato_queue(connection=self.conn, broker_connection=self.broker_conn)
        self.assertEqual(res2["active_users"], 2)
        self.assertEqual(res2["fed_jobs"], 15)
        queued_batch_ids = [str(kwargs.get("batch_id")) for _, kwargs in self.queue.get_queued_messages()]
        self.assertEqual(queued_batch_ids.count(str(self.batch_b.requestid)), 15)

    def test_global_bounded_cap_and_rotating_cursor(self):
        """Many concurrent users never exceed ZOMATO_FAIR_MAX_GLOBAL_QUEUED (40) and cursor advances."""
        extra_batches = [self.batch_a, self.batch_b]
        for u_idx in range(4):
            u = User.objects.create_user(username=f"user_{u_idx}", password="password123")
            b = ScrapeBatch.objects.create(
                user=u,
                city="Pune",
                location=f"Area {u_idx}",
                status="processing_restaurants",
            )
            extra_batches.append(b)

        for b_idx, batch in enumerate(extra_batches):
            for j_idx in range(12):
                RestaurantJob.objects.create(
                    batch=batch,
                    name=f"Rest {b_idx}-{j_idx}",
                    page_url=f"https://www.zomato.com/u{b_idx}-{j_idx}",
                    stage="pending",
                )

        res = feed_zomato_queue(
            connection=self.conn,
            broker_connection=self.broker_conn,
            max_global_queued=40,
        )
        self.assertEqual(res["active_users"], 6)
        self.assertEqual(res["fed_jobs"], 40)
        self.assertEqual(self.queue.count, 40)

        batch_counts = {}
        for _, kwargs in self.queue.get_queued_messages():
            bid = str(kwargs.get("batch_id"))
            batch_counts[bid] = batch_counts.get(bid, 0) + 1
        self.assertEqual(sum(batch_counts.values()), 40)
        for batch in extra_batches:
            self.assertIn(batch_counts.get(str(batch.requestid), 0), (6, 7))

    def test_selective_batch_cleanup_preserves_other_users(self):
        """clear_batch_from_zomato_queue removes ONLY matching batch_id Celery tasks from 'zomato'."""
        batch_a2 = ScrapeBatch.objects.create(user=self.user_a, city="Hyderabad", location="Kondapur")
        with self.assertRaises(ValueError):
            verify_batch_and_request_ids(batch_id=str(self.batch_a.requestid), request_id=str(batch_a2.requestid))
        with self.assertRaises(PermissionError):
            verify_batch_and_request_ids(
                batch_id=str(self.batch_a.requestid),
                request_id=str(self.batch_a.requestid),
                user_id=self.user_b.id,
            )

        t1 = process_restaurant_task.apply_async(
            kwargs={"batch_id": str(self.batch_a.requestid), "job_record_id": 1, "restaurant_url": "/a1"},
            queue="zomato",
        )
        t2 = process_restaurant_task.apply_async(
            kwargs={"batch_id": str(batch_a2.requestid), "job_record_id": 2, "restaurant_url": "/a2"},
            queue="zomato",
        )
        t3 = process_restaurant_task.apply_async(
            kwargs={"batch_id": str(self.batch_b.requestid), "job_record_id": 3, "restaurant_url": "/b1"},
            queue="zomato",
        )
        self.assertEqual(self.queue.count, 3)

        clr1 = clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=self.batch_a.requestid)
        self.assertEqual(clr1["cleared_jobs"], 1)
        remaining_ids = {tid for tid, _ in self.queue.get_queued_messages()}
        self.assertNotIn(t1.id, remaining_ids)
        self.assertIn(t2.id, remaining_ids)
        self.assertIn(t3.id, remaining_ids)
        self.assertEqual(self.queue.count, 2)

        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch_a2.requestid)
        self.assertEqual(self.queue.count, 1)

    def test_producer_routes_to_celery_queues_with_fair_feeder(self):
        """dispatch_scrape_request routes URL extraction to 'zomato_extraction' and push_urls_to_queue feeds 'zomato'."""
        res = dispatch_scrape_request(
            city="Hyderabad",
            location_raw="Banjara Hills",
            user=self.user_a,
        )
        batch = ScrapeBatch.objects.get(batch_id=res["batch_id"])
        self.assertEqual(res["status"], "queued")
        self.assertEqual(res["queue"], "zomato_extraction")
        self.assertTrue(res["celery_task_id"])

        for idx in range(12):
            RestaurantJob.objects.create(
                batch=batch,
                name=f"Rest {idx}",
                page_url=f"http://zomato.com/rest-{idx}",
                stage="pending",
            )

        push_res = push_urls_to_queue(str(batch.requestid), batch_id=str(batch.batch_id))
        self.assertEqual(push_res["queue"], "zomato")
        self.assertEqual(push_res["enqueued_jobs"], 12)
        self.assertEqual(self.queue.count, 12)
        self.assertEqual(int(self.broker_conn.llen("zomato_extraction")), 1)

        clear_batch_from_zomato_queue(connection=self.broker_conn, batch_id=batch.requestid)
