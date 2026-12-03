"""
views/auth_views.py
DRF Google OAuth 2.0 Authentication & Session Management APIViews.
"""

import logging
from django.conf import settings
from django.contrib.auth import login, logout
from django.contrib.auth.models import User
from google.auth.transport import requests as google_requests
from google.oauth2 import id_token
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.models import UserProfile
from scraper_app.serializers.auth_serializers import (
    GoogleCredentialSerializer,
    UserSessionSerializer,
)

logger = logging.getLogger("auth")


class GoogleAuthConfigAPIView(APIView):
    """Returns Google OAuth Client ID dynamically to the React frontend."""

    permission_classes = [permissions.AllowAny]
    authentication_classes = []

    def get(self, request) -> Response:
        return Response(
            {
                "client_id": getattr(settings, "GOOGLE_CLIENT_ID", ""),
                "status": "success",
            }
        )


class GoogleAuthLoginAPIView(APIView):
    """
    Validates Google ID Token received from Google Identity Services (GIS),
    upserts User + UserProfile (google_id PK), and initializes a Django session.
    """

    permission_classes = [permissions.AllowAny]
    authentication_classes = []

    def post(self, request) -> Response:
        serializer = GoogleCredentialSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(
                {"status": "error", "message": "Missing Google ID token credential"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        credential = serializer.validated_data["credential"]
        google_client_id = getattr(settings, "GOOGLE_CLIENT_ID", "")
        if not google_client_id:
            return Response(
                {"status": "error", "message": "Server Google Client ID not configured"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        try:
            id_info = id_token.verify_oauth2_token(
                credential,
                google_requests.Request(),
                google_client_id,
            )

            google_id = id_info.get("sub")
            email = id_info.get("email", "").strip().lower()
            name = id_info.get("name", "")
            picture = id_info.get("picture", "")
            email_verified = id_info.get("email_verified", True)

            if not google_id or not email:
                return Response(
                    {"status": "error", "message": "Invalid Google token payload"},
                    status=status.HTTP_400_BAD_REQUEST,
                )

            profile = UserProfile.objects.select_related("user").filter(google_id=google_id).first()
            if profile:
                user = profile.user
                if email and user.email != email:
                    user.email = email
                    user.save(update_fields=["email"])
            else:
                user = User.objects.filter(email=email).first()
                if not user:
                    username = email.split("@")[0]
                    base_username = username
                    counter = 1
                    while User.objects.filter(username=username).exists():
                        username = f"{base_username}_{counter}"
                        counter += 1

                    user = User.objects.create(
                        username=username,
                        email=email,
                        is_active=True,
                    )

                profile, _ = UserProfile.objects.update_or_create(
                    user=user,
                    defaults={
                        "google_id": google_id,
                        "avatar_url": picture,
                        "email_verified": bool(email_verified),
                    },
                )

            if name:
                parts = name.split(" ", 1)
                first_name = parts[0]
                last_name = parts[1] if len(parts) > 1 else ""
                if user.first_name != first_name or user.last_name != last_name:
                    user.first_name = first_name
                    user.last_name = last_name
                    user.save(update_fields=["first_name", "last_name"])

            if picture and profile.avatar_url != picture:
                profile.avatar_url = picture
                profile.save(update_fields=["avatar_url"])

            login(request._request, user)
            logger.info("User '%s' logged in successfully via Google OAuth 2.0 (Google ID: %s)", user.email, google_id)

            return Response(
                {
                    "status": "success",
                    "message": "Authenticated successfully",
                    "user": UserSessionSerializer(user).data,
                }
            )
        except ValueError as val_err:
            logger.warning("Google OAuth ID token verification failed: %s", val_err)
            return Response(
                {"status": "error", "message": f"Token verification failed: {str(val_err)}"},
                status=status.HTTP_401_UNAUTHORIZED,
            )
        except Exception as exc:
            logger.exception("Unexpected error in Google OAuth callback: %s", exc)
            return Response(
                {"status": "error", "message": f"Authentication error: {str(exc)}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )


class CurrentUserAPIView(APIView):
    """Returns currently authenticated session details, or authenticated=False."""

    permission_classes = [permissions.AllowAny]

    def get(self, request) -> Response:
        if not request.user or not request.user.is_authenticated:
            return Response({"authenticated": False, "user": None})

        return Response(
            {
                "authenticated": True,
                "user": UserSessionSerializer(request.user).data,
            }
        )


class LogoutAPIView(APIView):
    """Terminates active Django session and clears authentication cookies."""

    permission_classes = [permissions.AllowAny]
    authentication_classes = []

    def post(self, request) -> Response:
        django_req = request._request
        user_email = django_req.user.email if getattr(django_req, "user", None) and django_req.user.is_authenticated else "Anonymous"
        logout(django_req)
        logger.info("User '%s' logged out successfully.", user_email)
        return Response({"status": "success", "message": "Logged out successfully"})


google_auth_config = GoogleAuthConfigAPIView.as_view()
google_auth_callback = GoogleAuthLoginAPIView.as_view()
get_current_user = CurrentUserAPIView.as_view()
logout_view = LogoutAPIView.as_view()
