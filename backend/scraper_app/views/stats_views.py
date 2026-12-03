"""
views/stats_views.py
PostgreSQL Collection Telemetry APIView scoped to the authenticated user.
"""

from rest_framework import permissions
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.drf.permissions import is_staff_or_superuser
from scraper_app.models import ScrapeBatch
from scraper_app.serializers.batch_serializers import CollectionStatsSerializer


class CollectionStatsAPIView(APIView):
    """Returns dynamic PostgreSQL counts scoped to the requesting user (or global for staff)."""

    permission_classes = [permissions.IsAuthenticated]

    def get(self, request) -> Response:
        user = request.user
        scoped_user = None if is_staff_or_superuser(user) else user
        stats = ScrapeBatch.get_collection_stats(user=scoped_user)
        serializer = CollectionStatsSerializer(stats)
        return Response({"status": "success", "stats": serializer.data})


get_collection_stats_api = CollectionStatsAPIView.as_view()
