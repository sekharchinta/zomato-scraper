# Generated to drop unused columns from ScrapeBatch, RestaurantJob, and RestaurantRecord

from django.db import migrations, models


def _migrate_details_data_into_raw_data(apps, schema_editor):
    RestaurantRecord = apps.get_model("scraper_app", "RestaurantRecord")
    for rec in RestaurantRecord.objects.all().only("id", "details_data", "raw_data"):
        details_val = getattr(rec, "details_data", None)
        if not details_val or not isinstance(details_val, dict):
            continue
        raw = dict(rec.raw_data) if isinstance(rec.raw_data, dict) else {}
        if raw.get("restaurant_details") or raw.get("details"):
            continue
        raw["restaurant_details"] = {"page_data": {"sections": details_val}}
        RestaurantRecord.objects.filter(pk=rec.pk).update(raw_data=raw)


class Migration(migrations.Migration):

    dependencies = [
        ("scraper_app", "0011_alter_scrapebatch_status"),
    ]

    operations = [
        migrations.RunPython(_migrate_details_data_into_raw_data, migrations.RunPython.noop),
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
