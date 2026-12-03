# Generated to drop unused columns from ScrapeBatch, RestaurantJob, and RestaurantRecord

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("scraper_app", "0011_alter_scrapebatch_status"),
    ]

    operations = [
        migrations.RemoveField(
            model_name="scrapebatch",
            name="is_cached",
        ),
        migrations.RemoveField(
            model_name="scrapebatch",
            name="parsed_delivery",
        ),
        migrations.RemoveField(
            model_name="restaurantjob",
            name="extraction_task_id",
        ),
        migrations.RemoveField(
            model_name="restaurantrecord",
            name="details_data",
        ),
        migrations.RemoveField(
            model_name="restaurantrecord",
            name="number_of_pages",
        ),
        migrations.RemoveField(
            model_name="restaurantrecord",
            name="pages_scraped",
        ),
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
                ],
                default="queued",
                max_length=50,
            ),
        ),
    ]
