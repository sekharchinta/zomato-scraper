# Generated manually to update ScrapeBatch status label from RQ to Celery

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("scraper_app", "0010_scrapebatch_celery_task_fields"),
    ]

    operations = [
        migrations.AlterField(
            model_name="scrapebatch",
            name="status",
            field=models.CharField(
                choices=[
                    ("queued", "Queued in Celery"),
                    ("in_progress", "In Progress"),
                    ("extracting_urls", "Extracting Restaurant URLs"),
                    ("processing_restaurants", "Processing Restaurants & Reviews"),
                    ("terminated", "Terminated"),
                    ("completed", "Completed"),
                    ("failed", "Failed"),
                    ("cached", "Cached Result"),
                ],
                default="queued",
                max_length=50,
            ),
        ),
    ]
