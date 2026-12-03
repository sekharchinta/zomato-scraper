"""
Standardized DRF Exception Handler preserving Zomato-Scraper's API error schema.
"""

from rest_framework import exceptions, status
from rest_framework.views import exception_handler


def custom_exception_handler(exc, context):
    """
    Normalizes DRF error responses into:
      {"status": "error", "code": "...", "message": "...", ...}
    """
    response = exception_handler(exc, context)
    if response is None:
        return None

    if isinstance(exc, (exceptions.NotAuthenticated, exceptions.AuthenticationFailed)):
        response.status_code = status.HTTP_401_UNAUTHORIZED
        response.data = {
            "status": "error",
            "code": "unauthenticated",
            "message": "Authentication required. Please sign in with Google.",
        }
        return response

    if isinstance(exc, exceptions.PermissionDenied):
        detail = str(getattr(exc, "detail", "") or "Permission denied.")
        response.data = {
            "status": "error",
            "code": "permission_denied",
            "message": detail,
        }
        return response

    if isinstance(exc, exceptions.ValidationError):
        # Extract concise human-readable message alongside structured errors
        message = "Invalid request parameters."
        if isinstance(response.data, dict):
            first_key = next(iter(response.data), None)
            if first_key:
                first_val = response.data[first_key]
                msg_text = first_val[0] if isinstance(first_val, list) and first_val else first_val
                message = f"{first_key}: {msg_text}" if first_key != "non_field_errors" else str(msg_text)
        elif isinstance(response.data, list) and response.data:
            message = str(response.data[0])

        response.data = {
            "status": "error",
            "code": "validation_error",
            "message": message,
            "errors": response.data,
        }
        return response

    if isinstance(exc, exceptions.NotFound):
        response.data = {
            "status": "error",
            "code": "not_found",
            "message": str(getattr(exc, "detail", "Resource not found.")),
        }
        return response

    # Fallback for MethodNotAllowed, Throttled, etc.
    detail = response.data.get("detail") if isinstance(response.data, dict) else str(response.data)
    response.data = {
        "status": "error",
        "code": getattr(exc, "default_code", "error"),
        "message": str(detail or "Request failed."),
    }
    return response
