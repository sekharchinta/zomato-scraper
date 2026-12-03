"""
Custom DRF Renderers.
"""

from rest_framework.renderers import BaseRenderer


class UTF8CsvRenderer(BaseRenderer):
    """
    Allows DRF APIViews to negotiate 'text/csv' while streaming UTF-8 BOM CSV content.
    """

    media_type = "text/csv"
    format = "csv"
    charset = "utf-8"

    def render(self, data, accepted_media_type=None, renderer_context=None):
        if data is None:
            return b""
        if isinstance(data, bytes):
            return data
        return str(data).encode("utf-8")
