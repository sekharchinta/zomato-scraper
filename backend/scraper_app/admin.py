"""
Django Admin Configuration for Zomato Scraper Application.
Provides clean, standard, 100% plain-text display without colors or decorative markup:
1. Batches (ScrapeBatch) - shows completed jobs / total jobs in plain text, record count, and duration
2. Extracted Data (RestaurantRecord) - plain text restaurant attributes, ratings, and reviews
3. Pipeline Jobs (RestaurantJob) - individual restaurant jobs, stages, and URLs
4. Location Coordinates (LatLongData) - location queries and coordinate pairs
"""

import json
from django import forms
from django.contrib import admin, messages
from django.utils import timezone
from django_celery_beat.admin import (
    PeriodicTaskAdmin as BasePeriodicTaskAdmin,
    PeriodicTaskForm as BasePeriodicTaskForm,
)
from django_celery_beat.models import PeriodicTask, PeriodicTasks

from scraper_app.models import LatLongData, RestaurantJob, RestaurantRecord, ScrapeBatch, UserProfile


# Custom Admin Headers
admin.site.site_header = "Zomato Scraper Operations"
admin.site.site_title = "Zomato Scraper Admin"
admin.site.index_title = "Data Extraction, Batches & Job Monitoring"


# ==============================================================================
# 0. LATLONG DATA ADMIN (LatLongData)
# ==============================================================================
@admin.register(LatLongData)
class LatLongDataAdmin(admin.ModelAdmin):
    list_display = (
        "batch_id",
        "user_text",
        "search_query",
        "city",
        "entity_title",
        "latitude",
        "longitude",
        "created_at",
    )
    list_filter = ("city", "entity_type", "created_at")
    search_fields = ("requestid", "search_query", "city", "entity_title", "entity_name", "user__email", "user__username")
    readonly_fields = ("requestid", "created_at", "updated_at")
    ordering = ("-created_at",)
    list_per_page = 50

    def batch_id(self, obj: LatLongData) -> str:
        return str(obj.requestid)[:8] if obj.requestid else "-"
    batch_id.short_description = "Batch ID"
    batch_id.admin_order_field = "requestid"

    def user_text(self, obj: LatLongData) -> str:
        if not obj.user:
            return "Anonymous / System"
        return obj.user.email or obj.user.username
    user_text.short_description = "User"
    user_text.admin_order_field = "user__email"


# ==============================================================================
# 1. BATCHES ADMIN (ScrapeBatch)
# ==============================================================================
@admin.register(ScrapeBatch)
class ScrapeBatchAdmin(admin.ModelAdmin):
    list_display = (
        "requestid",
        "user_text",
        "location_text",
        "status_text",
        "jobs_progress",
        "saved_records",
        "created_at_text",
        "completed_at_text",
    )
    list_filter = ("status", "city", "created_at")
    search_fields = ("requestid", "city", "location", "user__email", "user__username")
    readonly_fields = (
        "requestid",
        "created_at",
        "updated_at",
        "started_at",
        "completed_at",
        "jobs_progress",
    )
    ordering = ("-created_at",)
    list_per_page = 25

    fieldsets = (
        ("Batch Identification", {
            "fields": ("requestid", "user", "city", "location", "status")
        }),
        ("Jobs & Extraction Progress", {
            "fields": ("jobs_progress", "progress", "total_restaurants", "completed_jobs", "failed_jobs", "scraped_details", "scraped_reviews")
        }),
        ("Coordinates & Spatial Data", {
            "classes": ("collapse",),
            "fields": ("latitude", "longitude", "fields")
        }),
        ("Execution Timestamps", {
            "fields": ("created_at", "started_at", "completed_at", "updated_at", "error_message")
        }),
    )

    def batch_id_short(self, obj: ScrapeBatch) -> str:
        return str(obj.requestid)[:8]
    batch_id_short.short_description = "Batch ID"
    batch_id_short.admin_order_field = "requestid"

    def user_text(self, obj: ScrapeBatch) -> str:
        if not obj.user:
            return "System / Anonymous"
        return obj.user.email or obj.user.username
    user_text.short_description = "User"
    user_text.admin_order_field = "user__email"

    def location_text(self, obj: ScrapeBatch) -> str:
        city = (obj.city or "").title()
        loc = obj.location or "All"
        if loc and loc.lower() != city.lower():
            return f"{city} ({loc})"
        return city
    location_text.short_description = "City & Location"
    location_text.admin_order_field = "city"

    def status_text(self, obj: ScrapeBatch) -> str:
        return str(obj.status or "queued").replace("_", " ").title()
    status_text.short_description = "Status"
    status_text.admin_order_field = "status"

    def jobs_progress(self, obj: ScrapeBatch) -> str:
        total = obj.total_restaurants or 0
        done = obj.completed_jobs or 0
        pct = min(100, int((done / total * 100))) if total > 0 else (100 if obj.status == "completed" else 0)
        return f"{done} / {total} ({pct}%)"
    jobs_progress.short_description = "Completed / Total Jobs"
    jobs_progress.admin_order_field = "completed_jobs"

    def saved_records(self, obj: ScrapeBatch) -> int:
        count = RestaurantRecord.objects.filter(requestid=obj).count()
        if count == 0 and (obj.status == "completed" or obj.progress == 100):
            return obj.completed_jobs or 0
        return count
    saved_records.short_description = "Saved Records"

    def created_at_text(self, obj: ScrapeBatch) -> str:
        if not obj.created_at:
            return "-"
        return timezone.localtime(obj.created_at).strftime("%b %d, %H:%M")
    created_at_text.short_description = "Created"
    created_at_text.admin_order_field = "created_at"

    def completed_at_text(self, obj: ScrapeBatch) -> str:
        if not obj.completed_at:
            return "-"
        return timezone.localtime(obj.completed_at).strftime("%b %d, %H:%M")
    completed_at_text.short_description = "Completed"
    completed_at_text.admin_order_field = "completed_at"


# ==============================================================================
# 2. JOBS - EXTRACTED DATA ADMIN (RestaurantRecord)
# ==============================================================================
@admin.register(RestaurantRecord)
class RestaurantRecordAdmin(admin.ModelAdmin):
    list_display = (
        "name",
        "city",
        "location",
        "rating_display",
        "cost_display",
        "phone_number",
        "total_reviews",
        "status",
        "scraped_at",
    )
    list_filter = ("status", "city", "rating", "scraped_at")
    search_fields = (
        "requestid__requestid",
        "name",
        "city",
        "location",
        "phone_number",
        "canonical_url",
        "pageurl",
        "address",
        "restaurant_id",
    )
    readonly_fields = (
        "id",
        "requestid",
        "scraped_at",
        "created_at",
        "updated_at",
        "reviews_display",
        "delivery_document_display",
    )
    ordering = ("-scraped_at",)
    list_per_page = 50

    fieldsets = (
        ("Request & Batch Information", {
            "fields": ("requestid", "status", "scraped_at", "created_at", "updated_at")
        }),
        ("Restaurant Details", {
            "fields": ("name", "restaurant_id", "city", "location", "address", "phone_number")
        }),
        ("Web URLs", {
            "fields": ("pageurl", "canonical_url")
        }),
        ("Dining & Operations", {
            "fields": ("cuisines", "timing", "rating", "votes", "costof_two")
        }),
        ("Customer Reviews", {
            "fields": ("total_reviews", "reviews_display")
        }),
        ("Normalized Delivery Payload", {
            "classes": ("collapse",),
            "fields": ("delivery_document_display",)
        }),
    )

    def batch_id(self, obj: RestaurantRecord) -> str:
        return str(obj.requestid_id)[:8] if obj.requestid_id else "-"
    batch_id.short_description = "Batch ID"
    batch_id.admin_order_field = "requestid__requestid"

    def rating_display(self, obj: RestaurantRecord) -> str:
        r = obj.rating or "-"
        votes = obj.votes or "0"
        if r and r != "-":
            return f"{r} ({votes} votes)"
        return "-"
    rating_display.short_description = "Rating"
    rating_display.admin_order_field = "rating"

    def cost_display(self, obj: RestaurantRecord) -> str:
        cost = str(obj.costof_two or "").strip()
        if not cost:
            return "-"
        if not cost.startswith("₹"):
            return f"₹{cost}"
        return cost
    cost_display.short_description = "Cost for Two"

    def reviews_display(self, obj: RestaurantRecord) -> str:
        if not obj.reviews:
            return "No reviews recorded."
        lines = []
        for r in obj.reviews:
            user = r.get("user_name", "Anonymous")
            rating = r.get("rating", "-")
            text = r.get("review_text", "")
            lines.append(f"[{rating}] {user}: {text}")
        return "\n\n".join(lines)
    reviews_display.short_description = "Customer Reviews"

    def delivery_document_display(self, obj: RestaurantRecord) -> str:
        if not obj.delivery_document:
            return "No delivery document recorded."
        return json.dumps(obj.delivery_document, indent=2, ensure_ascii=False)
    delivery_document_display.short_description = "Parsed Delivery Document"


# ==============================================================================
# 3. INPUTS ADMIN (RestaurantJob: Input URL, Restaurant Name, Stage, and Retries)
# ==============================================================================
@admin.register(RestaurantJob)
class RestaurantJobAdmin(admin.ModelAdmin):
    list_display = (
        "name",
        "batch__requestid",
        "stage_display",
        "retries_display",
        "restaurant_id",
        "created_at_text",
    )
    list_filter = ("stage", "secondary_attempt_done", "created_at")
    search_fields = ("name", "page_url", "batch__requestid", "restaurant_id")
    readonly_fields = ("name", "page_url", "batch", "restaurant_id", "stage", "created_at", "updated_at")
    ordering = ("-id",)
    list_per_page = 40

    def batch_id(self, obj: RestaurantJob) -> str:
        return str(obj.batch_id)[:8] if obj.batch_id else "-"
    batch_id.short_description = "Batch ID"
    batch_id.admin_order_field = "batch__requestid"

    def stage_display(self, obj: RestaurantJob) -> str:
        return str(obj.stage or "pending").replace("_", " ").title()
    stage_display.short_description = "Stage"
    stage_display.admin_order_field = "stage"

    def retries_display(self, obj: RestaurantJob) -> str:
        count = obj.retries_count or 0
        if obj.secondary_attempt_done:
            return f"{count} (Requeued)"
        return str(count)
    retries_display.short_description = "Retries"
    retries_display.admin_order_field = "retries_count"

    def created_at_text(self, obj: RestaurantJob) -> str:
        if not obj.created_at:
            return "-"
        return timezone.localtime(obj.created_at).strftime("%b %d, %H:%M")
    created_at_text.short_description = "Created"
    created_at_text.admin_order_field = "created_at"


# ==============================================================================
# 4. USER PROFILES ADMIN (UserProfile)
# ==============================================================================
@admin.register(UserProfile)
class UserProfileAdmin(admin.ModelAdmin):
    list_display = (
        "user_email",
        "user_name",
        "google_id_short",
        "email_verified",
        "created_at_text",
    )
    list_filter = ("email_verified", "created_at")
    search_fields = ("user__email", "user__first_name", "user__last_name", "google_id")
    readonly_fields = ("created_at", "updated_at")
    ordering = ("-created_at",)
    list_per_page = 25

    fieldsets = (
        ("User Identification", {
            "fields": ("user", "google_id", "email_verified")
        }),
        ("Profile Details", {
            "fields": ("avatar_url",)
        }),
        ("Timestamps", {
            "fields": ("created_at", "updated_at")
        }),
    )

    def user_email(self, obj: UserProfile) -> str:
        return obj.user.email or obj.user.username
    user_email.short_description = "Email"
    user_email.admin_order_field = "user__email"

    def user_name(self, obj: UserProfile) -> str:
        name = f"{obj.user.first_name} {obj.user.last_name}".strip()
        return name if name else "-"
    user_name.short_description = "Name"
    user_name.admin_order_field = "user__first_name"

    def google_id_short(self, obj: UserProfile) -> str:
        return str(obj.google_id)[:12] + "..." if obj.google_id and len(obj.google_id) > 12 else str(obj.google_id)
    google_id_short.short_description = "Google ID"

    def created_at_text(self, obj: UserProfile) -> str:
        if not obj.created_at:
            return "-"
        return timezone.localtime(obj.created_at).strftime("%b %d, %Y %H:%M")
    created_at_text.short_description = "Joined"
    created_at_text.admin_order_field = "created_at"


# ==============================================================================
# 5. PERIODIC TASKS ADMIN (Superuser-only per-task jobs_limit in django_celery_beat)
# ==============================================================================
class ZomatoPeriodicTaskForm(BasePeriodicTaskForm):
    """Extends django-celery-beat's PeriodicTaskForm with a per-task `jobs_limit` field."""

    jobs_limit = forms.IntegerField(
        required=False,
        min_value=1,
        max_value=500,
        label="Jobs Limit Per Run",
        help_text=(
            "Optional max jobs this scheduled task processes/pushes per run (1-500). "
            "Stored automatically inside Keyword arguments (kwargs) as {\"jobs_limit\": N}. "
            "Leave empty to use the task default (40 for fair-feeder; all for failed recovery)."
        ),
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if self.instance and self.instance.pk and self.instance.kwargs:
            try:
                parsed = json.loads(self.instance.kwargs)
                if isinstance(parsed, dict) and parsed.get("jobs_limit") is not None:
                    self.fields["jobs_limit"].initial = parsed["jobs_limit"]
            except (TypeError, ValueError):
                pass

    def clean(self):
        cleaned_data = super().clean()
        raw_kwargs = cleaned_data.get("kwargs") or "{}"
        try:
            kw = json.loads(raw_kwargs)
        except (TypeError, ValueError):
            return cleaned_data

        if not isinstance(kw, dict):
            return cleaned_data

        jobs_limit = cleaned_data.get("jobs_limit")
        if jobs_limit is not None:
            kw["jobs_limit"] = int(jobs_limit)
        elif "jobs_limit" in self.changed_data:
            kw.pop("jobs_limit", None)

        cleaned_data["kwargs"] = json.dumps(kw)
        return cleaned_data


try:
    admin.site.unregister(PeriodicTask)
except admin.sites.NotRegistered:
    pass


@admin.register(PeriodicTask)
class ZomatoPeriodicTaskAdmin(BasePeriodicTaskAdmin):
    """Superuser-only PeriodicTask admin with inline `Jobs Limit Per Run` per task."""

    form = ZomatoPeriodicTaskForm
    list_display = (
        "name",
        "enabled",
        "jobs_limit_display",
        "scheduler",
        "interval",
        "start_time",
        "last_run_at",
        "one_off",
    )
    actions = (
        "enable_tasks",
        "disable_tasks",
        "toggle_tasks",
        "run_tasks",
        "push_queue_now",
        "recover_failed_now",
    )
    fieldsets = (
        (
            None,
            {
                "fields": ("name", "regtask", "task", "jobs_limit", "enabled", "description"),
                "classes": ("extrapretty", "wide"),
            },
        ),
        *BasePeriodicTaskAdmin.fieldsets[1:],
    )

    def _is_superuser(self, request) -> bool:
        return bool(getattr(request, "user", None) and request.user.is_authenticated and request.user.is_superuser)

    def has_module_permission(self, request) -> bool:
        return self._is_superuser(request)

    def has_view_permission(self, request, obj=None) -> bool:
        return self._is_superuser(request)

    def has_change_permission(self, request, obj=None) -> bool:
        return self._is_superuser(request)

    def has_add_permission(self, request) -> bool:
        return self._is_superuser(request)

    def has_delete_permission(self, request, obj=None) -> bool:
        return self._is_superuser(request)

    def jobs_limit_display(self, obj: PeriodicTask) -> str:
        try:
            kw = json.loads(obj.kwargs or "{}")
            if isinstance(kw, dict) and kw.get("jobs_limit") is not None:
                return str(kw["jobs_limit"])
        except (TypeError, ValueError):
            pass
        if obj.name == "fair-feeder-every-1-minute":
            return "40 (default)"
        if obj.name == "recover-failed-jobs-every-5-minutes":
            return "All (default)"
        return "-"
    jobs_limit_display.short_description = "Jobs Limit"

    def save_model(self, request, obj: PeriodicTask, form, change) -> None:
        super().save_model(request, obj, form, change)
        PeriodicTasks.update_changed()
        if obj.name == "fair-feeder-every-1-minute":
            from scraper_app.views.fair_queue_views import set_configured_max_queue_jobs

            limit_val = None
            try:
                kw = json.loads(obj.kwargs or "{}")
                if isinstance(kw, dict) and kw.get("jobs_limit") is not None:
                    limit_val = int(kw["jobs_limit"])
            except (TypeError, ValueError):
                limit_val = form.cleaned_data.get("jobs_limit")
            set_configured_max_queue_jobs(limit_val)

    @admin.action(description="Push queued jobs to Redis now (using configured fair-feeder limit)")
    def push_queue_now(self, request, queryset):
        from scraper_app.views.fair_queue_views import feed_zomato_queue, get_configured_max_queue_jobs

        limit = get_configured_max_queue_jobs()
        res = feed_zomato_queue(max_global_queued=limit)
        self.message_user(
            request,
            f"Pushed {res.get('fed_jobs', 0)} job(s) into 'zomato' (limit={limit}, Redis len={res.get('queued_in_redis', 0)}).",
            messages.SUCCESS,
        )

    @admin.action(description="Recover failed jobs to Redis now")
    def recover_failed_now(self, request, queryset):
        from scraper_app.views.failed_jobs_views import FailedJobsHandler

        pt = PeriodicTask.objects.filter(name="recover-failed-jobs-every-5-minutes").first()
        limit = None
        if pt and pt.kwargs:
            try:
                kw = json.loads(pt.kwargs)
                if isinstance(kw, dict) and kw.get("jobs_limit") is not None:
                    limit = int(kw["jobs_limit"])
            except (TypeError, ValueError):
                pass
        res = FailedJobsHandler().process_failed_jobs(max_jobs=limit)
        if res.get("status") == "busy":
            self.message_user(
                request,
                "Failed-job recovery is already running in another worker; skipped this run.",
                messages.WARNING,
            )
            return
        self.message_user(
            request,
            f"Recovered {res.get('requeued_count', 0)} failed job(s) back to 'zomato' ({res.get('fallback_saved_count', 0)} finalized).",
            messages.SUCCESS,
        )

