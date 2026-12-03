"""
Custom Test Runner for PostgreSQL without requiring CREATEDB privilege.
Reuses existing database and schema 'zomato' while isolating test changes via transaction rollbacks,
and isolates Redis & Celery test DBs without touching live Redis DBs (1, 3, 4).
"""

from django.conf import settings
from django.test.runner import DiscoverRunner
from redis import Redis


class PostgresSchemaTestRunner(DiscoverRunner):
    """
    Test runner that runs tests within transaction rollbacks on the existing PostgreSQL database,
    and flushes the isolated test Redis DBs cleanly before and after tests.
    """

    def _flush_test_redis_db(self) -> None:
        host = getattr(settings, "REDIS_HOST", "127.0.0.1")
        port = int(getattr(settings, "REDIS_PORT", 6379))
        password = getattr(settings, "REDIS_PASSWORD", None)
        test_dbs = {
            int(getattr(settings, "REDIS_DB", 2)),
            int(getattr(settings, "CELERY_REDIS_DB", 5)),
            int(getattr(settings, "CELERY_RESULT_REDIS_DB", 6)),
        }
        for db_num in test_dbs:
            if db_num in (1, 3, 4):
                continue
            try:
                conn = Redis(host=host, port=port, db=db_num, password=password)
                conn.flushdb()
            except Exception:
                pass

    def setup_databases(self, **kwargs):
        self._flush_test_redis_db()
        return []

    def teardown_databases(self, old_config, **kwargs):
        self._flush_test_redis_db()
