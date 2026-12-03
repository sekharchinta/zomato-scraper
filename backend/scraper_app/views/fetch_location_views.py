"""
views/fetch_location_views.py
Step 2 of Pipeline: Fetches stored LatLongData locations from PostgreSQL for frontend display.
Contains both the retrieval query helper `get_stored_locations` and DRF `FetchLocationsAPIView`.
"""

import uuid
from typing import Any, Dict, List, Optional
from rest_framework import generics, permissions
from rest_framework.response import Response

from scraper_app.drf.permissions import is_staff_or_superuser
from scraper_app.models import LatLongData
from scraper_app.serializers.location_serializers import LatLongDataSerializer


def get_stored_locations(
    query: Optional[str] = None,
    request_id: Optional[Any] = None,
    limit: int = 50,
    user: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """Retrieves stored location records from 'latlong_data' table by request_id or query."""
    qs = LatLongData.objects.all()
    if user is not None and getattr(user, "is_authenticated", False) and not is_staff_or_superuser(user):
        qs = qs.filter(user=user)
    if request_id:
        qs = qs.filter(requestid=request_id)
    if query:
        clean_query = str(query or "").strip()
        qs = qs.filter(search_query__iexact=clean_query)
    records = qs.order_by("-created_at")[:limit]
    return LatLongDataSerializer(records, many=True).data


class FetchLocationsAPIView(generics.ListAPIView):
    """
    DRF ListAPIView for fetching saved locations from 'latlong_data'.
    Chosen ListAPIView because this endpoint strictly reads and filters
    persisted LatLongData rows scoped to the authenticated user (or all for staff).
    """

    serializer_class = LatLongDataSerializer
    permission_classes = [permissions.IsAuthenticated]

    def get_queryset(self):
        qs = LatLongData.objects.all()
        user = self.request.user
        if not is_staff_or_superuser(user):
            qs = qs.filter(user=user)

        request_id = self.kwargs.get("request_id") or self.request.query_params.get("request_id")
        if request_id:
            try:
                qs = qs.filter(requestid=uuid.UUID(str(request_id).strip()))
            except ValueError:
                return qs.none()

        query = str(self.request.query_params.get("query") or "").strip()
        if query:
            qs = qs.filter(search_query__iexact=query)

        city = str(self.request.query_params.get("city") or "").strip()
        if city:
            qs = qs.filter(city__iexact=city)

        exclude_all = str(self.request.query_params.get("exclude_all") or "").lower() in ("1", "true", "yes")
        if exclude_all:
            qs = qs.exclude(entity_type="all")

        try:
            limit = max(1, min(500, int(self.request.query_params.get("limit", 100))))
        except (ValueError, TypeError):
            limit = 100

        return qs.order_by("-created_at")[:limit]

    def list(self, request, *args, **kwargs) -> Response:
        queryset = self.get_queryset()
        serializer = self.get_serializer(queryset, many=True)
        return Response(
            {
                "status": "success",
                "total": len(serializer.data),
                "locations": serializer.data,
            }
        )


fetch_locations_api = FetchLocationsAPIView.as_view()
