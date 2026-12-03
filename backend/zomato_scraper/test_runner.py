"""
Custom Test Runner for PostgreSQL without requiring CREATEDB privilege.
Reuses existing database and schema 'zomato' while isolating test changes via transaction rollbacks,
and isolates Redis & Celery test DBs without touching live Redis DBs (1, 3, 4).
"""

from urllib.parse import urlparse

from django.conf import settings
from django.test.runner import DiscoverRunner
from redis import Redis


def _parse_redis_url_target(url: str):
    if not url:
        return None
    parsed = urlparse(url)
    host = parsed.hostname or getattr(settings, "REDIS_HOST", "127.0.0.1")
    port = int(parsed.port or getattr(settings, "REDIS_PORT", 6379))
    password = parsed.password if parsed.password is not None else getattr(settings, "REDIS_PASSWORD", None)
    path_db = (parsed.path or "").lstrip("/")
    db_num = int(path_db) if path_db.isdigit() else 0
    return (host, port, db_num, password)


class PostgresSchemaTestRunner(DiscoverRunner):
    """
    Test runner that runs tests within transaction rollbacks on the existing PostgreSQL database,
    and flushes the isolated test Redis DBs cleanly before and after tests.
    """

    def _flush_test_redis_db(self) -> None:
        host = getattr(settings, "REDIS_HOST", "127.0.0.1")
        port = int(getattr(settings, "REDIS_PORT", 6379))
        password = getattr(settings, "REDIS_PASSWORD", None)

        targets = {
            (host, port, int(getattr(settings, "REDIS_DB", 2)), password),
            (host, port, int(getattr(settings, "CELERY_REDIS_DB", 5)), password),
            (host, port, int(getattr(settings, "CELERY_RESULT_REDIS_DB", 6)), password),
        }
        for url_attr in ("CELERY_BROKER_URL", "CELERY_RESULT_BACKEND"):
            parsed_target = _parse_redis_url_target(str(getattr(settings, url_attr, "") or ""))
            if parsed_target is not None:
                targets.add(parsed_target)

        protected_dbs = {1, 3, 4}
        for t_host, t_port, db_num, t_pass in targets:
            if db_num in protected_dbs:
                raise RuntimeError(f"Refusing to flush protected live Redis DB {db_num} on {t_host}:{t_port}.")
            try:
                conn = Redis(host=t_host, port=t_port, db=db_num, password=t_pass)
                conn.flushdb()
            except Exception:
                pass

    def setup_databases(self, **kwargs):
        self._flush_test_redis_db()
        return []

    def teardown_databases(self, old_config, **kwargs):
        self._flush_test_redis_db()
