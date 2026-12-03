"""
views/csrf_views.py
Issues CSRF cookie tokens for SPA/browser API clients.
"""

from django.utils.decorators import method_decorator
from django.views.decorators.csrf import ensure_csrf_cookie
from rest_framework import permissions
from rest_framework.response import Response
from rest_framework.views import APIView


@method_decorator(ensure_csrf_cookie, name="get")
class CsrfTokenAPIView(APIView):
    """Issues a fresh Django CSRF token cookie for browser sessions."""

    permission_classes = [permissions.AllowAny]
    authentication_classes = []

    def get(self, request) -> Response:
        return Response({"status": "success", "detail": "CSRF cookie set"})


csrf_token_view = CsrfTokenAPIView.as_view()
