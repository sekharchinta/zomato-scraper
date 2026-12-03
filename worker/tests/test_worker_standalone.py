"""
Standalone test suite for pure-Celery worker_app verifying:
1. Zero dependency on backend/, Django, DRF, psycopg2, or scraping/parsing modules.
2. No duplicated business logic files inside worker_app/.
3. Exact Celery wire compatibility (`scraper_app.tasks.*` names, queues, IST timezone).
4. Isolated worker CLI roles (`extraction`, `restaurant`, `scheduler`, `all`).
5. HTTP dispatch to `/api/internal/worker/*` with X-Worker-Secret, 503 retry backoff, network retry, and 500 failure.
"""

import ast
import pathlib
import sys
import unittest
from unittest.mock import MagicMock, patch

import requests

from worker_app import tasks as worker_tasks
from worker_app.celery_app import celery_app
from worker_app.run import build_worker_argv


class TestPureCeleryWorkerPackage(unittest.TestCase):
    def test_01_zero_backend_db_or_business_logic_imports(self):
        """AST & file check: worker_app is pure Celery and never imports backend/Django/psycopg2/scraping."""
        app_dir = pathlib.Path(__file__).resolve().parent.parent / "worker_app"

        removed_logic_files = {
            "db.py",
            "redis_conn.py",
            "scraper.py",
            "parser.py",
            "alerts.py",
            "url_extractor.py",
            "restaurant_pipeline.py",
            "fair_feeder.py",
            "failed_recovery.py",
        }
        present_files = {p.name for p in app_dir.glob("*.py")}
        self.assertEqual(present_files, {"__init__.py", "celery_app.py", "config.py", "run.py", "tasks.py"})
        self.assertTrue(present_files.isdisjoint(removed_logic_files))

        forbidden = {
            "django",
            "rest_framework",
            "django_celery_beat",
            "zomato_scraper",
            "scraper_app",
            "backend",
            "psycopg2",
            "bs4",
            "playwright",
        }
        for py_file in app_dir.glob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".")[0]
                        self.assertNotIn(top, forbidden, f"{py_file.name} imports forbidden module {top}")
                elif isinstance(node, ast.ImportFrom) and node.module:
                    top = node.module.split(".")[0]
                    self.assertNotIn(top, forbidden, f"{py_file.name} imports from forbidden module {top}")

        for mod_name in ("rest_framework", "django_celery_beat", "zomato_scraper", "scraper_app", "django.conf", "psycopg2"):
            self.assertNotIn(mod_name, sys.modules, f"Forbidden module '{mod_name}' was loaded into worker process!")

    def test_02_celery_wire_names_queues_and_ist(self):
        """worker_app.celery_app preserves wire-compatible task names, queues, and IST timezone."""
        self.assertEqual(celery_app.conf.timezone, "Asia/Kolkata")
        self.assertFalse(celery_app.conf.enable_utc)
        expected_tasks = {
            "scraper_app.tasks.extract_urls_task": "zomato_extraction",
            "scraper_app.tasks.process_restaurant_task": "zomato",
            "scraper_app.tasks.run_fair_feeder": "zomato_scheduler",
            "scraper_app.tasks.recover_failed_restaurant_jobs": "zomato_scheduler",
        }
        for tname, qname in expected_tasks.items():
            self.assertIn(tname, celery_app.tasks)
            self.assertEqual(celery_app.conf.task_routes[tname]["queue"], qname)

    def test_03_build_worker_argv_isolated_roles(self):
        """Worker CLI launcher binds isolated queues and role hostnames."""
        argv_e, q_e, h_e, c_e = build_worker_argv(role="extraction", workers=2)
        argv_r, q_r, h_r, c_r = build_worker_argv(role="restaurant", workers=6)
        argv_s, q_s, h_s, c_s = build_worker_argv(role="scheduler", workers=2)
        argv_a, q_a, h_a, c_a = build_worker_argv(role="all", workers=4)

        self.assertEqual(q_e, "zomato_extraction")
        self.assertEqual(q_r, "zomato")
        self.assertEqual(q_s, "zomato_scheduler")
        self.assertEqual(q_a, "zomato,zomato_extraction,zomato_scheduler")
        self.assertTrue(h_e.startswith("worker-extraction-"))
        self.assertTrue(h_r.startswith("worker-restaurant-"))
        self.assertTrue(h_s.startswith("worker-scheduler-"))
        self.assertTrue(h_a.startswith("worker-all-"))
        self.assertIn("--concurrency=2", argv_e)
        self.assertIn("--concurrency=6", argv_r)
        self.assertIn("--concurrency=2", argv_s)
        self.assertIn("--concurrency=4", argv_a)
        self.assertEqual((c_e, c_r, c_s, c_a), (2, 6, 2, 4))

    def test_04_dispatch_tasks_200_success_headers_and_payloads(self):
        """All 4 Celery tasks forward payloads via POST to backend internal API with X-Worker-Secret."""
        ok_resp = MagicMock()
        ok_resp.status_code = 200
        ok_resp.json.return_value = {"status": "completed", "ok": True}

        calls = []

        def _fake_post(url, json=None, headers=None, timeout=None, allow_redirects=True):
            self.assertFalse(allow_redirects)
            calls.append((url, json, headers, timeout))
            return ok_resp

        with patch.dict(
            "os.environ",
            {
                "BACKEND_INTERNAL_URL": "http://backend:8000/",
                "WORKER_INTERNAL_SECRET": "test-secret-123",
                "WORKER_BACKEND_TIMEOUT": "120",
                "WORKER_REQUIRE_TLS": "false",
            },
        ), patch("worker_app.tasks.requests.post", side_effect=_fake_post):
            res_ext = worker_tasks.extract_urls_task.apply(
                args=["batch-1", "Hyderabad"],
                kwargs={"push_to_queue": True},
            ).get()
            res_rest = worker_tasks.process_restaurant_task.apply(
                args=["batch-1"],
                kwargs={"job_record_id": 42, "restaurant_url": "/hyd/demo/info", "name": "Demo"},
            ).get()
            res_feed = worker_tasks.run_fair_feeder.apply(kwargs={"jobs_limit": 20}).get()
            res_rec = worker_tasks.recover_failed_restaurant_jobs.apply(kwargs={"jobs_limit": 10}).get()

        self.assertEqual(res_ext["status"], "completed")
        self.assertEqual(res_rest["status"], "completed")
        self.assertEqual(res_feed["status"], "completed")
        self.assertEqual(res_rec["status"], "completed")
        self.assertEqual(
            [c[0] for c in calls],
            [
                "http://backend:8000/api/internal/worker/extract-urls/",
                "http://backend:8000/api/internal/worker/process-restaurant/",
                "http://backend:8000/api/internal/worker/run-fair-feeder/",
                "http://backend:8000/api/internal/worker/recover-failed/",
            ],
        )
        for _, payload, headers, timeout in calls:
            self.assertEqual(headers["X-Worker-Secret"], "test-secret-123")
            self.assertEqual(timeout, 120)
            self.assertIn("task_id", payload)
            self.assertIn("retries", payload)
            self.assertIn("max_retries", payload)

    def test_05_dispatch_503_retry_network_retry_and_500_fatal(self):
        """_dispatch_to_backend retries on 503/network error when allow_retry=True and fails on 500."""
        class _RetryTriggered(Exception):
            pass

        fake_task = MagicMock()
        fake_task.request.id = "celery-task-1"
        fake_task.request.retries = 1
        fake_task.max_retries = 3
        fake_task.retry.side_effect = _RetryTriggered("scheduled retry")

        resp_503 = MagicMock()
        resp_503.status_code = 503
        resp_503.json.return_value = {"status": "retry", "countdown": 7, "error": "Transient Zomato 429"}

        base_env = {
            "BACKEND_INTERNAL_URL": "http://127.0.0.1:8000",
            "WORKER_INTERNAL_SECRET": "test-secret-123",
            "WORKER_REQUIRE_TLS": "false",
        }
        with patch.dict("os.environ", base_env), patch(
            "worker_app.tasks.requests.post", return_value=resp_503
        ):
            with self.assertRaises(_RetryTriggered):
                worker_tasks._dispatch_to_backend(
                    fake_task,
                    "/api/internal/worker/process-restaurant/",
                    {"batch_id": "b1"},
                    allow_retry=True,
                )
        fake_task.retry.assert_called_once()
        self.assertEqual(fake_task.retry.call_args.kwargs["countdown"], 7)

        fake_task.retry.reset_mock()
        with patch.dict("os.environ", base_env), patch(
            "worker_app.tasks.requests.post", side_effect=requests.ConnectionError("connection reset")
        ):
            with self.assertRaises(_RetryTriggered):
                worker_tasks._dispatch_to_backend(
                    fake_task,
                    "/api/internal/worker/extract-urls/",
                    {"batch_id": "b1"},
                    allow_retry=True,
                )
        fake_task.retry.assert_called_once()
        self.assertEqual(fake_task.retry.call_args.kwargs["countdown"], 2)

        fake_task.retry.reset_mock()
        resp_500 = MagicMock()
        resp_500.status_code = 500
        resp_500.json.return_value = {"status": "failed", "retry": False, "error": "Exhausted retries"}
        with patch.dict("os.environ", base_env), patch(
            "worker_app.tasks.requests.post", return_value=resp_500
        ):
            with self.assertRaises(RuntimeError) as ctx:
                worker_tasks._dispatch_to_backend(
                    fake_task,
                    "/api/internal/worker/process-restaurant/",
                    {"batch_id": "b1"},
                    allow_retry=True,
                )
        self.assertIn("Exhausted retries", str(ctx.exception))
        fake_task.retry.assert_not_called()

    def test_06_fail_closed_without_secret_or_with_tls_required(self):
        """Missing WORKER_INTERNAL_SECRET or plaintext URL with WORKER_REQUIRE_TLS=true fails without HTTP call."""
        fake_task = MagicMock()
        fake_task.request.id = "celery-task-sec"
        fake_task.request.retries = 0
        fake_task.max_retries = 3

        with patch.dict("os.environ", {"WORKER_INTERNAL_SECRET": ""}, clear=False), patch(
            "worker_app.tasks.requests.post"
        ) as m_post:
            with self.assertRaises(RuntimeError):
                worker_tasks._dispatch_to_backend(fake_task, "/api/internal/worker/run-fair-feeder/", {})
            m_post.assert_not_called()

        with patch.dict(
            "os.environ",
            {
                "WORKER_INTERNAL_SECRET": "strong-secret",
                "BACKEND_INTERNAL_URL": "http://remote.example.com:8000",
                "WORKER_REQUIRE_TLS": "true",
            },
            clear=False,
        ), patch("worker_app.tasks.requests.post") as m_post:
            with self.assertRaises(RuntimeError):
                worker_tasks._dispatch_to_backend(fake_task, "/api/internal/worker/run-fair-feeder/", {})
            m_post.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
