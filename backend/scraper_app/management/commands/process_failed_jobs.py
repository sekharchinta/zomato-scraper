"""
Management command to process failed jobs across Celery / PostgreSQL:
- Retries recoverable failed jobs up to max 3 retries.
- Resumes at failure point (restaurant details vs reviews).
- If max 3 retries are exhausted, persists fallback data to PostgreSQL and settles the batch.
"""

from typing import Any
from django.core.management.base import BaseCommand
from scraper_app.views.failed_jobs_views import FailedJobsHandler


class Command(BaseCommand):
    help = "Process failed Celery jobs: retry up to max 3 retries or save fallback data to PostgreSQL"

    def handle(self, *args: Any, **options: Any) -> None:
        self.stdout.write(self.style.SUCCESS("=" * 70))
        self.stdout.write(self.style.SUCCESS("      ZOMATO SCRAPER FAILED JOBS RECOVERY CONTROLLER"))
        self.stdout.write(self.style.SUCCESS("=" * 70))

        handler = FailedJobsHandler()
        counts_before = handler.get_failed_counts()
        self.stdout.write(f"Failed jobs before processing: {counts_before}")

        result = handler.process_failed_jobs()

        self.stdout.write(f"• Requeued for retry (max 3): {result['requeued_count']}")
        self.stdout.write(f"• Final fallbacks safely persisted in DB: {result['fallback_saved_count']}")

        counts_after = handler.get_failed_counts()
        self.stdout.write(f"Failed jobs remaining: {counts_after}")
        self.stdout.write(self.style.SUCCESS("=" * 70))
