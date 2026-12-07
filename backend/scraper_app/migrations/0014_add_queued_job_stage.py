# Generated manually to add 'queued' stage to RestaurantJob

from django.db import migrations, models


def _promote_pushed_pending_jobs_to_queued(apps, schema_editor):
    RestaurantJob = apps.get_model("scraper_app", "RestaurantJob")
    RestaurantJob.objects.filter(stage="pending", celery_task_id__gt="").exclude(
        celery_task_id__startswith="claiming:"
    ).update(stage="queued")


class Migration(migrations.Migration):

    dependencies = [
        ("scraper_app", "0013_remove_extracting_urls_status"),
    ]

    operations = [
        migrations.AlterField(
            model_name="restaurantjob",
            name="stage",
            field=models.CharField(
                choices=[
                    ("pending", "Pending"),
                    ("queued", "Queued in Celery"),
                    ("processing_details", "Processing Restaurant Details"),
                    ("details_failed", "Details Failed"),
                    ("details_done", "Details Extracted"),
                    ("processing_reviews", "Processing Reviews"),
                    ("reviews_failed", "Reviews Failed"),
                    ("completed", "Completed"),
                    ("failed_all_retries", "Failed All Retries"),
                    ("terminated", "Terminated"),
                ],
                db_index=True,
                default="pending",
                max_length=50,
            ),
        ),
        migrations.RunPython(_promote_pushed_pending_jobs_to_queued, migrations.RunPython.noop),
    ]
