"""Tests for the unified RedisTimeSeries collector and Grafana dashboard definitions."""

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[2]
COLLECTOR_DIR = REPO_ROOT / "monitoring" / "redis-timeseries-collector"
DASHBOARDS_DIR = REPO_ROOT / "monitoring" / "grafana" / "dashboards"
DATASOURCES_DIR = REPO_ROOT / "monitoring" / "grafana" / "provisioning" / "datasources"

sys.path.insert(0, str(COLLECTOR_DIR))
import collector  # noqa: E402


SAMPLE_FLOWER_METRICS = """
# HELP flower_worker_online Worker online status
# TYPE flower_worker_online gauge
flower_worker_online{worker="worker-extraction-1@abc"} 1.0
flower_worker_online{worker="worker-restaurant-1@def"} 1.0
flower_worker_online{worker="worker-scheduler-1@ghi"} 1.0
# HELP flower_worker_number_of_currently_executing_tasks Executing tasks
# TYPE flower_worker_number_of_currently_executing_tasks gauge
flower_worker_number_of_currently_executing_tasks{worker="worker-extraction-1@abc"} 1.0
flower_worker_number_of_currently_executing_tasks{worker="worker-restaurant-1@def"} 4.0
flower_worker_number_of_currently_executing_tasks{worker="worker-scheduler-1@ghi"} 0.0
# HELP flower_events_total Number of events
# TYPE flower_events_total counter
flower_events_total{task="scraper_app.tasks.process_restaurant_task",type="task-succeeded",worker="worker-restaurant-1@def"} 100.0
flower_events_total{task="scraper_app.tasks.process_restaurant_task",type="task-failed",worker="worker-restaurant-1@def"} 2.0
# HELP flower_task_runtime_seconds Task runtime
# TYPE flower_task_runtime_seconds histogram
flower_task_runtime_seconds_bucket{le="0.05",task="t",worker="w"} 50.0
flower_task_runtime_seconds_bucket{le="0.1",task="t",worker="w"} 95.0
flower_task_runtime_seconds_bucket{le="0.5",task="t",worker="w"} 100.0
flower_task_runtime_seconds_bucket{le="+Inf",task="t",worker="w"} 100.0
flower_task_runtime_seconds_sum{task="t",worker="w"} 6.0
flower_task_runtime_seconds_count{task="t",worker="w"} 100.0
"""


class TestCollectorParsingAndCalculations(unittest.TestCase):
    def test_parse_proc_meminfo_and_stat(self):
        meminfo = "MemTotal:       16000000 kB\nMemAvailable:    4000000 kB\n"
        avail_bytes, used_pct = collector.parse_proc_meminfo(meminfo)
        self.assertEqual(avail_bytes, 4000000 * 1024)
        self.assertEqual(used_pct, 75.0)

        stat = "cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 50 0 25 400 25 0 0 0 0 0\n"
        idle, total = collector.parse_proc_stat_cpu(stat)
        self.assertEqual(idle, 850)
        self.assertEqual(total, 1000)

    def test_compute_docker_container_metrics(self):
        stats = {
            "cpu_stats": {
                "cpu_usage": {"total_usage": 2_000_000_000, "percpu_usage": [1, 1]},
                "system_cpu_usage": 20_000_000_000,
                "online_cpus": 2,
            },
            "precpu_stats": {
                "cpu_usage": {"total_usage": 1_000_000_000},
                "system_cpu_usage": 10_000_000_000,
            },
            "memory_stats": {
                "usage": 500_000_000,
                "stats": {"inactive_file": 100_000_000},
            },
        }
        cpu_pct, mem_bytes = collector.compute_docker_container_metrics(stats)
        self.assertAlmostEqual(cpu_pct, 20.0, places=2)
        self.assertEqual(mem_bytes, 400_000_000)

    def test_collect_flower_samples_parses_workers_rates_and_p95(self):
        cfg = collector.CollectorConfig()
        state = collector.CollectorState()
        mock_resp = MagicMock()
        mock_resp.text = SAMPLE_FLOWER_METRICS
        mock_resp.raise_for_status = MagicMock()

        with patch("collector.requests.get", return_value=mock_resp):
            samples_1 = collector.collect_flower_samples(cfg, state, now_mono=100.0)
            by_key_1 = {s.key: s.value for s in samples_1}
            self.assertEqual(by_key_1["zomato:celery:workers:online:total"], 3.0)
            self.assertEqual(by_key_1["zomato:celery:workers:online:restaurant"], 1.0)
            self.assertEqual(by_key_1["zomato:celery:executing:total"], 5.0)
            self.assertEqual(by_key_1["zomato:celery:executing:restaurant"], 4.0)
            self.assertAlmostEqual(by_key_1["zomato:celery:runtime:avg_seconds"], 0.06, places=4)
            self.assertAlmostEqual(by_key_1["zomato:celery:runtime:p95_seconds"], 0.1, places=4)

            # Second poll with +15 succeeded events over 15s -> 1.0 ops/sec
            updated_text = SAMPLE_FLOWER_METRICS.replace("100.0\nflower_events_total{task=\"scraper_app.tasks.process_restaurant_task\",type=\"task-failed\"", "115.0\nflower_events_total{task=\"scraper_app.tasks.process_restaurant_task\",type=\"task-failed\"")
            mock_resp.text = updated_text
            samples_2 = collector.collect_flower_samples(cfg, state, now_mono=115.0)
            by_key_2 = {s.key: s.value for s in samples_2}
            self.assertAlmostEqual(by_key_2["zomato:celery:events:rate:task_succeeded"], 1.0, places=4)

    def test_collect_django_samples_emits_phase1_overview_and_postgres_keys(self):
        cfg = collector.CollectorConfig(django_metrics_secret="secret")
        mock_resp = MagicMock()
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {
            "queued": 10,
            "completed": 20,
            "failed": 2,
            "batches_by_status": {"in_progress": 1, "completed": 3},
            "jobs_by_stage": {"pending": 10, "completed": 20, "failed_all_retries": 2},
            "totals": {
                "batches": 4,
                "restaurants_discovered": 32,
                "restaurants_stored": 20,
                "details_scraped": 22,
                "reviews_scraped": 150,
                "job_retries": 5,
                "oldest_active_batch_age_seconds": 42.5,
            },
            "postgres": {
                "connections_total": 8,
                "connections_active": 2,
                "db_size_bytes": 12345678,
            },
        }

        with patch("collector.requests.get", return_value=mock_resp):
            samples = collector.collect_django_samples(cfg)
        by_key = {s.key: s.value for s in samples}
        self.assertEqual(by_key["zomato:jobs:queued"], 10.0)
        self.assertEqual(by_key["zomato:jobs:completed"], 20.0)
        self.assertEqual(by_key["zomato:jobs:failed"], 2.0)
        self.assertEqual(by_key["zomato:batches:status:in_progress"], 1.0)
        self.assertEqual(by_key["zomato:jobs:stage:pending"], 10.0)
        self.assertEqual(by_key["zomato:overview:oldest_active_batch_age_seconds"], 42.5)
        self.assertEqual(by_key["zomato:infra:postgres:connections_total"], 8.0)
        self.assertEqual(by_key["zomato:jobs:completed:interval"], 0.0)

    def test_collect_django_samples_tracks_interval_completed_delta(self):
        cfg = collector.CollectorConfig(django_metrics_secret="secret")
        state = collector.CollectorState()
        mock_resp = MagicMock()
        mock_resp.raise_for_status = MagicMock()

        with patch("collector.requests.get", return_value=mock_resp):
            mock_resp.json.return_value = {"queued": 10, "completed": 100, "failed": 0}
            first = {s.key: s.value for s in collector.collect_django_samples(cfg, state)}
            self.assertEqual(first["zomato:jobs:completed:interval"], 0.0)

            mock_resp.json.return_value = {"queued": 6, "completed": 106, "failed": 0}
            second = {s.key: s.value for s in collector.collect_django_samples(cfg, state)}
            self.assertEqual(second["zomato:jobs:completed:interval"], 6.0)

            mock_resp.json.return_value = {"queued": 6, "completed": 106, "failed": 0}
            third = {s.key: s.value for s in collector.collect_django_samples(cfg, state)}
            self.assertEqual(third["zomato:jobs:completed:interval"], 0.0)


class TestGrafanaDashboardsUseRedisTimeSeriesOnly(unittest.TestCase):
    def test_all_dashboards_are_valid_json_and_prometheus_free(self):
        expected_files = {
            "zomato-job-monitoring.json",
            "zomato-overview.json",
            "zomato-celery.json",
            "zomato-infrastructure.json",
        }
        actual_files = {p.name for p in DASHBOARDS_DIR.glob("*.json")}
        self.assertEqual(actual_files, expected_files)

        for path in sorted(DASHBOARDS_DIR.glob("*.json")):
            raw = path.read_text(encoding="utf-8")
            self.assertNotIn("prometheus", raw.lower(), f"{path.name} still references prometheus")
            data = json.loads(raw)
            self.assertGreater(len(data.get("panels", [])), 0, f"{path.name} has no panels")
            for panel in data["panels"]:
                ds = panel["datasource"]
                self.assertEqual(ds["type"], "redis-datasource", f"{path.name} panel {panel['id']}")
                self.assertEqual(ds["uid"], "eg68ent00tblsb", f"{path.name} panel {panel['id']}")
                for target in panel.get("targets", []):
                    self.assertIn(target.get("command"), ("ts.range", "ts.mrange", "ts.get"))
                    self.assertEqual(target["datasource"]["type"], "redis-datasource")

    def test_only_redis_timeseries_datasource_is_provisioned(self):
        yml_files = [p.name for p in DATASOURCES_DIR.glob("*.yml")]
        self.assertEqual(yml_files, ["redis-timeseries.yml"])
        content = (DATASOURCES_DIR / "redis-timeseries.yml").read_text(encoding="utf-8")
        self.assertIn("uid: eg68ent00tblsb", content)
        self.assertIn("url: redis://127.0.0.1:6379", content)


if __name__ == "__main__":
    unittest.main()
