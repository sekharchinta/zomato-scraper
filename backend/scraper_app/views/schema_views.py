"""
views/schema_views.py
Exposes default & customizable restaurant output fields for frontend column selection.
"""

from rest_framework import permissions
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.views.parser_views import ALL_FIELDS, DEFAULT_FIELDS, EXAMPLE_SCHEMA_DOCUMENT


class SchemaFieldsAPIView(APIView):
    """Read-only metadata APIView returning schema field choices and sample structure."""

    permission_classes = [permissions.IsAuthenticated]

    def get(self, request) -> Response:
        return Response(
            {
                "status": "success",
                "default_fields": DEFAULT_FIELDS,
                "all_fields": ALL_FIELDS,
                "example_format": EXAMPLE_SCHEMA_DOCUMENT,
            }
        )


get_schema_fields_api = SchemaFieldsAPIView.as_view()
