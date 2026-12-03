"""
views/scrape_data_views.py
Reads extracted restaurant & delivery records from PostgreSQL 'zomato_restaurants'
with dynamic field projection strictly scoped per batch and owner.
"""

from typing import Any, Dict
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.drf.permissions import IsBatchOwnerOrStaff
from scraper_app.models import RestaurantRecord
from scraper_app.views.base_views import BatchLookupMixin
from scraper_app.views.parser_views import DEFAULT_FIELDS


class ScrapeDataAPIView(BatchLookupMixin, APIView):
    """
    DRF APIView returning projected restaurant documents for a specific batch.
    Chosen APIView because field selection (`?fields=...`) dynamically projects keys
    from RestaurantRecord.delivery_document JSON rather than fixed model columns.
    """

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def get(self, request, request_id: str) -> Response:
        req = self.resolve_batch(request_id)
        if not req:
            return Response({"status": "error", "message": "Request ID not found"}, status=status.HTTP_404_NOT_FOUND)
        self.check_object_permissions(request, req)

        if req.status in ["queued", "pending"]:
            return Response(
                {
                    "status": "queued",
                    "message": "This request is queued in Redis and has not started extraction yet. Viewing queued requests is disabled.",
                    "data": [],
                    "fields": [],
                    "total_count": 0,
                }
            )

        custom_fields_param = request.query_params.get("fields")
        if custom_fields_param:
            fields = [f.strip() for f in custom_fields_param.split(",") if f.strip()]
        elif req.fields_selected and len(req.fields_selected) > 0:
            fields = req.fields_selected
        else:
            fields = DEFAULT_FIELDS

        limit = int(request.query_params.get("limit", 200))
        skip = int(request.query_params.get("skip", 0))

        records = RestaurantRecord.get_delivery_records(
            query={"batch_id": req.batch_id},
            fields=fields,
            limit=limit,
            skip=skip,
        )

        formatted_list = []
        for doc in records:
            row: Dict[str, Any] = {}
            for f in fields:
                row[f] = doc.get(f)
            if "restaurant_id" not in row and doc.get("_id"):
                row["restaurant_id"] = doc.get("_id")
            formatted_list.append(row)

        return Response(
            {
                "status": "success",
                "request_id": request_id,
                "batch_id": str(req.batch_id),
                "total_records": len(formatted_list),
                "fields": fields,
                "data": formatted_list,
            }
        )


get_scrape_data_api = ScrapeDataAPIView.as_view()
