"""
Serializers for Pipeline Execution APIs:
1. StartScrapeSerializer / UrlExtractionSerializer (URL extraction -> zomato_jobs)
2. ProducerEnqueueSerializer (DB pending jobs -> Redis user queues)
3. WorkerAssignSerializer (WorkerManager pool assignment)
4. FailedJobRequeueSerializer (FailedJobsHandler verification & requeueing)
"""

import re
from rest_framework import serializers


class StartScrapeSerializer(serializers.Serializer):
    """Validates scrape batch dispatch and URL extraction inputs."""

    city = serializers.CharField(required=False, allow_blank=True, default="", trim_whitespace=True)
    location = serializers.JSONField(required=False, allow_null=True, default=None)
    selected_fields = serializers.ListField(
        child=serializers.CharField(allow_blank=False),
        required=False,
        allow_null=True,
        default=None,
    )
    restaurant_url = serializers.CharField(required=False, allow_blank=True, allow_null=True, default=None)
    url = serializers.CharField(required=False, allow_blank=True, allow_null=True, default=None)
    max_pages = serializers.IntegerField(required=False, allow_null=True, min_value=1, default=None)
    clear_queue = serializers.BooleanField(required=False, default=False)
    request_id = serializers.CharField(required=False, allow_blank=True, allow_null=True, default=None)
    batch_id = serializers.CharField(required=False, allow_blank=True, allow_null=True, default=None)

    def validate(self, attrs):
        city = str(attrs.get("city") or "").strip()
        restaurant_url = attrs.get("restaurant_url") or attrs.get("url")

        # Mirror existing behavior: detect pasted restaurant URL inside the city input
        if not restaurant_url and city:
            if (
                "zomato.com" in city
                or city.startswith("http://")
                or city.startswith("https://")
                or re.search(r"/(?:order|info|reviews|photos)", city)
            ):
                restaurant_url = city

        attrs["city"] = city
        attrs["restaurant_url"] = restaurant_url

        location_raw = attrs.get("location")
        req_id = attrs.get("request_id") or attrs.get("batch_id")
        if not req_id and isinstance(location_raw, dict):
            req_id = location_raw.get("request_id")
        attrs["resolved_request_id"] = req_id

        if not city and not restaurant_url:
            raise serializers.ValidationError("Please provide either a city/location or a Zomato restaurant URL.")
        return attrs


class UrlExtractionSerializer(serializers.Serializer):
    """Validates explicit standalone URL extraction requests that persist pending RestaurantJob rows."""

    batch_id = serializers.UUIDField(required=False, allow_null=True)
    request_id = serializers.UUIDField(required=False, allow_null=True)
    city = serializers.CharField(required=False, allow_blank=True, default="")
    location = serializers.JSONField(required=False, allow_null=True, default=None)
    selected_fields = serializers.ListField(
        child=serializers.CharField(allow_blank=False),
        required=False,
        allow_null=True,
        default=None,
    )
    max_pages = serializers.IntegerField(required=False, allow_null=True, min_value=1, default=None)
    push_to_queue = serializers.BooleanField(required=False, default=False)

    def validate(self, attrs):
        resolved_id = attrs.get("request_id") or attrs.get("batch_id")
        attrs["resolved_request_id"] = str(resolved_id) if resolved_id else None
        if not attrs["resolved_request_id"] and not str(attrs.get("city") or "").strip():
            raise serializers.ValidationError("Provide either 'request_id'/'batch_id' or 'city'.")
        return attrs


class ProducerEnqueueSerializer(serializers.Serializer):
    """Optional options when manually pushing pending DB jobs for a batch to Redis queue."""

    start_workers = serializers.BooleanField(required=False, default=False)


class WorkerAssignSerializer(serializers.Serializer):
    """Validates WorkerManager assignment requests for per-user restaurant/review pools."""

    queue_name = serializers.CharField(required=False, allow_blank=True, default="")
    workers_per_user = serializers.IntegerField(required=False, min_value=1, max_value=8, default=2)
    mode = serializers.ChoiceField(
        choices=["notify", "burst"],
        required=False,
        default="notify",
    )


class FailedJobRequeueSerializer(serializers.Serializer):
    """Validates failed job inspection / requeue parameters."""

    request_id = serializers.CharField(required=False, allow_blank=True, allow_null=True, default=None)
    batch_id = serializers.CharField(required=False, allow_blank=True, allow_null=True, default=None)

    def validate(self, attrs):
        attrs["resolved_batch_id"] = str(attrs.get("request_id") or attrs.get("batch_id") or "").strip() or None
        return attrs
