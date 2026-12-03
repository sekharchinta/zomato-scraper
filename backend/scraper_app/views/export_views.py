"""
views/export_views.py
Streams batch-isolated PostgreSQL restaurant records as a UTF-8 BOM CSV download.
"""

import csv
import io
import json
import re
from django.http import Http404, HttpResponse
from rest_framework import permissions
from rest_framework.renderers import JSONRenderer
from rest_framework.views import APIView

from scraper_app.drf.permissions import IsBatchOwnerOrStaff
from scraper_app.drf.renderers import UTF8CsvRenderer
from scraper_app.models import RestaurantRecord
from scraper_app.views.base_views import BatchLookupMixin
from scraper_app.views.parser_views import DEFAULT_FIELDS


class ExportCsvAPIView(BatchLookupMixin, APIView):
    """
    DRF APIView with JSONRenderer (for 401/403 errors) + UTF8CsvRenderer (for CSV downloads).
    Preserves DRF authentication + IsBatchOwnerOrStaff while returning
    attachment headers and UTF-8 BOM formatting compatible with Excel.
    """

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]
    renderer_classes = [JSONRenderer, UTF8CsvRenderer]

    def get(self, request, request_id: str) -> HttpResponse:
        req = self.resolve_batch(request_id)
        if not req:
            raise Http404("Request ID not found")
        self.check_object_permissions(request, req)

        custom_fields_param = request.query_params.get("fields")
        if custom_fields_param:
            fields = [f.strip() for f in custom_fields_param.split(",") if f.strip()]
        elif req.fields_selected and len(req.fields_selected) > 0:
            fields = req.fields_selected
        else:
            fields = DEFAULT_FIELDS

        records = RestaurantRecord.get_delivery_records(
            query={"batch_id": req.batch_id},
            fields=fields,
        )

        clean_city = re.sub(r"[^\w\-]", "_", str(req.city or "city")).strip("_")
        clean_loc = re.sub(r"[^\w\-]", "_", str(req.location or "all")).strip("_")
        short_id = str(req.batch_id)[:8]
        filename = f"zomato_{clean_city}_{clean_loc}_{short_id}.csv"

        buf = io.StringIO()
        buf.write("\ufeff")
        writer = csv.writer(buf)
        writer.writerow(fields)

        for doc in records:
            row = []
            for f in fields:
                val = doc.get(f)
                if isinstance(val, (list, dict)):
                    if f == "reviews" and isinstance(val, list):
                        val_str = f"{len(val)} reviews: " + "; ".join(
                            f"[{r.get('user_name', 'User')} ({r.get('rating', '-')})]: {r.get('review_text', '')[:60]}"
                            for r in val[:3]
                        )
                    else:
                        val_str = json.dumps(val, ensure_ascii=False)
                else:
                    val_str = str(val if val is not None else "")
                row.append(val_str)
            writer.writerow(row)

        response = HttpResponse(buf.getvalue(), content_type="text/csv")
        response["Content-Disposition"] = f'attachment; filename="{filename}"'
        response["Access-Control-Expose-Headers"] = "Content-Disposition"
        return response


export_csv_api = ExportCsvAPIView.as_view()
