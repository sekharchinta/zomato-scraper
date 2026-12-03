"""
views/base_views.py
Shared DRF Mixins for Multi-Tenant Batch Lookup and Permission Verification.
"""

import uuid
from typing import Optional
from django.db import models
from rest_framework.exceptions import NotFound

from scraper_app.drf.permissions import IsBatchOwnerOrStaff, is_staff_or_superuser
from scraper_app.models import ScrapeBatch


class BatchLookupMixin:
    """
    Reusable mixin providing consistent ScrapeBatch UUID/string lookup,
    user-scoped queryset filtering, and DRF IsBatchOwnerOrStaff checks.
    """

    permission_classes = [IsBatchOwnerOrStaff]

    @staticmethod
    def resolve_batch(request_id: str) -> Optional[ScrapeBatch]:
        clean_id = str(request_id or "").strip()
        if not clean_id:
            return None
        try:
            return ScrapeBatch.objects.get(request_id=clean_id)
        except ScrapeBatch.DoesNotExist:
            try:
                lookup_val = uuid.UUID(clean_id) if len(clean_id) == 36 else clean_id
                return ScrapeBatch.objects.get(batch_id=lookup_val)
            except Exception:
                return None

    def get_authorized_batch(self, request, request_id: str) -> ScrapeBatch:
        batch = self.resolve_batch(request_id)
        if not batch:
            raise NotFound(f"Request ID or Batch '{request_id}' not found.")
        self.check_object_permissions(request, batch)
        return batch

    @staticmethod
    def get_user_scope_q(user) -> models.Q:
        if user and user.is_authenticated and not is_staff_or_superuser(user):
            return models.Q(user=user)
        return models.Q()
