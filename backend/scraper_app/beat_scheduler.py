"""
scraper_app/beat_scheduler.py
Preserves manual Django Admin edits (such as `jobs_limit` in PeriodicTask.kwargs,
custom intervals, or enabled toggles) across Celery Beat restarts while still seeding
missing `CELERY_BEAT_SCHEDULE` entries cleanly.
"""

from django_celery_beat.models import PeriodicTask # type: ignore
from django_celery_beat.schedulers import DatabaseScheduler # pyright: ignore[reportMissingImports]


class ZomatoDatabaseScheduler(DatabaseScheduler):
    """Extends `django_celery_beat` `DatabaseScheduler` without overwriting existing Admin schedules."""

    def update_from_dict(self, mapping):
        missing = {
            name: entry_fields
            for name, entry_fields in (mapping or {}).items()
            if not PeriodicTask.objects.filter(name=name).exists()
        }
        if missing:
            super().update_from_dict(missing)
        else:
            # Refresh in-memory schedule cache cleanly without touching existing DB rows.
            self._schedule = self.all_as_schedule()
