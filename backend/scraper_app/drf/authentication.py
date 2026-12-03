"""
Custom DRF Authentication Classes for Zomato-Scraper.
"""

from rest_framework.authentication import SessionAuthentication


class ApiSessionAuthentication(SessionAuthentication):
    """
    Extends DRF SessionAuthentication so unauthenticated requests receive
    HTTP 401 Unauthorized (instead of DRF's default 403 Forbidden), matching
    the frontend login interceptor and multi-tenant isolation contract.
    """

    def authenticate_header(self, request) -> str:
        return 'Session realm="api"'
