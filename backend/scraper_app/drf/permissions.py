"""
Reusable DRF Object-Level Multi-Tenant Permissions.
"""

from rest_framework.permissions import BasePermission


def is_staff_or_superuser(user) -> bool:
    """Returns True if user is authenticated staff or superuser."""
    return bool(
        user
        and user.is_authenticated
        and (getattr(user, "is_staff", False) or getattr(user, "is_superuser", False))
    )


class IsBatchOwnerOrStaff(BasePermission):
    """
    Ensures regular users can only access, start, terminate, delete, or export
    ScrapeBatch resources they own, while staff/superusers have full oversight.
    """

    message = "Permission denied: You cannot access or modify another user's extraction batch."

    def has_object_permission(self, request, view, obj) -> bool:
        user = getattr(request, "user", None)
        if not user or not user.is_authenticated:
            return False
        if is_staff_or_superuser(user):
            return True

        owner_id = getattr(obj, "user_id", None)
        if owner_id is None and hasattr(obj, "batch"):
            owner_id = getattr(obj.batch, "user_id", None)
        if owner_id is None and getattr(view, "allow_unowned_batch", False):
            return True
        return owner_id == user.id


class IsLocationOwnerOrStaff(BasePermission):
    """Scopes LatLongData records strictly to the user who created them (or staff)."""

    message = "Permission denied: You cannot access another user's saved locations."

    def has_object_permission(self, request, view, obj) -> bool:
        user = getattr(request, "user", None)
        if not user or not user.is_authenticated:
            return False
        if is_staff_or_superuser(user):
            return True
        return getattr(obj, "user_id", None) == user.id


class IsSuperUser(BasePermission):
    """Restricts queue capacity configuration and manual dispatch strictly to superusers."""

    message = "Permission denied: Superuser privileges required."

    def has_permission(self, request, view) -> bool:
        user = getattr(request, "user", None)
        return bool(user and user.is_authenticated and getattr(user, "is_superuser", False))
