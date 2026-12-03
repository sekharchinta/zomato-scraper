"""
Serializers for ScrapeBatch, RestaurantJob, and Collection Telemetry.
"""

from rest_framework import serializers

from scraper_app.models import RestaurantJob, RestaurantRecord, ScrapeBatch


class ScrapeBatchSummarySerializer(serializers.ModelSerializer):
    """Serializes running or queued ScrapeBatch state cleanly."""

    batch_id = serializers.SerializerMethodField()
    request_id = serializers.SerializerMethodField()

    class Meta:
        model = ScrapeBatch
        fields = [
            "batch_id",
            "request_id",
            "city",
            "location",
            "status",
            "progress",
            "total_restaurants",
            "completed_jobs",
            "failed_jobs",
            "created_at",
        ]

    def get_batch_id(self, obj: ScrapeBatch) -> str:
        return str(obj.batch_id)

    def get_request_id(self, obj: ScrapeBatch) -> str:
        return obj.request_id


class CompletedBatchSerializer(serializers.ModelSerializer):
    """Serializes completed/terminated batch records with CSV link and record counts."""

    batch_id = serializers.SerializerMethodField()
    request_id = serializers.SerializerMethodField()
    records_count = serializers.SerializerMethodField()
    csv_url = serializers.SerializerMethodField()

    class Meta:
        model = ScrapeBatch
        fields = [
            "batch_id",
            "request_id",
            "city",
            "location",
            "status",
            "total_restaurants",
            "completed_jobs",
            "records_count",
            "created_at",
            "completed_at",
            "csv_url",
        ]

    def get_batch_id(self, obj: ScrapeBatch) -> str:
        return str(obj.batch_id)

    def get_request_id(self, obj: ScrapeBatch) -> str:
        return obj.request_id

    def get_records_count(self, obj: ScrapeBatch) -> int:
        rec_count = RestaurantRecord.objects.filter(requestid=obj).count()
        if rec_count == 0:
            res_ids = list(
                RestaurantJob.objects.filter(batch=obj, stage="completed").values_list("restaurant_id", flat=True)
            )
            if res_ids:
                rec_count = RestaurantRecord.objects.filter(restaurant_id__in=res_ids).count()
        if rec_count == 0 and (obj.status == "completed" or obj.progress == 100):
            rec_count = obj.completed_jobs or obj.total_restaurants or obj.scraped_details
        return rec_count

    def get_csv_url(self, obj: ScrapeBatch) -> str:
        return f"/api/export-csv/{obj.batch_id}/"


class RestaurantJobSerializer(serializers.ModelSerializer):
    """Serializes individual RestaurantJob status & stage progression in zomato_jobs."""

    batch_id = serializers.SerializerMethodField()

    class Meta:
        model = RestaurantJob
        fields = [
            "id",
            "batch_id",
            "celery_task_id",
            "restaurant_id",
            "name",
            "page_url",
            "stage",
            "last_review_page",
            "total_review_pages",
            "retries_count",
            "secondary_attempt_done",
            "error_message",
            "started_at",
            "completed_at",
            "created_at",
            "updated_at",
        ]

    def get_batch_id(self, obj: RestaurantJob) -> str:
        return str(obj.batch_id)


class CollectionStatsSerializer(serializers.Serializer):
    """Validates/formats global or user-scoped PostgreSQL collection counts."""

    restaurants_urls = serializers.IntegerField()
    restaurants_data = serializers.IntegerField()
    reviews = serializers.IntegerField()
    delivery_data = serializers.IntegerField()
    total_batches = serializers.IntegerField()
    total_jobs = serializers.IntegerField()
    total_restaurants = serializers.IntegerField()
