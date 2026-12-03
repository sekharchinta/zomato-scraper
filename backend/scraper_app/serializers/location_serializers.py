"""
Serializers for Location Gathering (search-locations) and Persisted Location Fetching.
"""

from rest_framework import serializers

from scraper_app.models import LatLongData


class SearchLocationInputSerializer(serializers.Serializer):
    """Validates incoming location search queries before live Zomato suggestion lookup."""

    query = serializers.CharField(
        required=True,
        allow_blank=False,
        trim_whitespace=True,
        max_length=255,
        error_messages={
            "required": "Query parameter is required",
            "blank": "Query parameter is required",
        },
    )
    request_id = serializers.UUIDField(required=False, allow_null=True)


class LatLongDataSerializer(serializers.ModelSerializer):
    """Serializes persisted PostgreSQL LatLongData records for frontend display."""

    request_id = serializers.SerializerMethodField()
    latitude = serializers.SerializerMethodField()
    longitude = serializers.SerializerMethodField()

    class Meta:
        model = LatLongData
        fields = [
            "id",
            "request_id",
            "search_query",
            "city",
            "entity_id",
            "entity_type",
            "entity_title",
            "entity_name",
            "latitude",
            "longitude",
            "place_id",
            "cell_id",
            "delivery_subzone_id",
            "created_at",
        ]
        read_only_fields = fields

    def get_request_id(self, obj: LatLongData):
        return str(obj.requestid) if obj.requestid else None

    def get_latitude(self, obj: LatLongData):
        return float(obj.latitude) if obj.latitude is not None else None

    def get_longitude(self, obj: LatLongData):
        return float(obj.longitude) if obj.longitude is not None else None
