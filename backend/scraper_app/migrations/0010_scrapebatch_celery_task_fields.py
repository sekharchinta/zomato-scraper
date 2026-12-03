# Generated manually to match ScrapeBatch Celery task tracking fields

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("scraper_app", "0009_remove_restaurantjob_rq_job_id_and_more"),
    ]

    operations = [
        migrations.AddField(
            model_name="scrapebatch",
            name="celery_task_id",
            field=models.CharField(
                blank=True,
                db_index=True,
                default="",
                help_text="Latest Celery task ID assigned to this batch",
                max_length=120,
            ),
        ),
        migrations.AddField(
            model_name="scrapebatch",
            name="extraction_task_id",
            field=models.CharField(
                blank=True,
                db_index=True,
                default="",
                help_text="Celery task ID assigned to URL extraction",
                max_length=120,
            ),
        ),
    ]
