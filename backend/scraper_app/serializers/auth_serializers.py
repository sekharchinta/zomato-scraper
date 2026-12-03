"""
Serializers for Google OAuth 2.0 Authentication & User Sessions.
"""

from rest_framework import serializers


class GoogleCredentialSerializer(serializers.Serializer):
    """Validates incoming Google Identity Services (GIS) JWT credential payload."""

    credential = serializers.CharField(
        required=True,
        allow_blank=False,
        trim_whitespace=True,
        error_messages={
            "required": "Missing Google ID token credential",
            "blank": "Missing Google ID token credential",
        },
    )


class UserSessionSerializer(serializers.Serializer):
    """Formats authenticated user & UserProfile details for frontend sessions."""

    id = serializers.IntegerField(read_only=True)
    google_id = serializers.SerializerMethodField()
    email = serializers.EmailField(read_only=True)
    name = serializers.SerializerMethodField()
    avatar = serializers.SerializerMethodField()
    is_staff = serializers.BooleanField(read_only=True)

    def _get_profile(self, user):
        try:
            return user.profile if hasattr(user, "profile") else None
        except Exception:
            return None

    def get_google_id(self, user) -> str:
        profile = self._get_profile(user)
        return (profile.google_id or "") if profile else ""

    def get_avatar(self, user) -> str:
        profile = self._get_profile(user)
        return (profile.avatar_url or "") if profile else ""

    def get_name(self, user) -> str:
        return f"{user.first_name} {user.last_name}".strip() or user.username
