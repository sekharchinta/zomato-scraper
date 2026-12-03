"""
views/url_extraction_views.py
Step 3 of Pipeline: Contains complete URL extraction logic (UserURLExtractor,
_execute_user_url_extraction, _scrape_location_coordinates) and DRF views
(StartScrapeAPIView, ExtractUrlsAPIView) that extract restaurant URLs and persist
pending RestaurantJob rows in PostgreSQL 'zomato_jobs'.
"""

import json
import logging
import time
from typing import Any, Dict, List, Optional
from django.conf import settings
from django.utils import timezone
from rest_framework import generics, permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from config import BASE_URL, DEFAULT_HEADERS, RESTAURANTS_API_URL
from scraper import (
    ZomatoScraper,
    build_locus_cookie,
    extract_restaurant_page_url,
    extract_zomato_preloaded_state,
    fetch_city_html_fallback,
)
from scraper_app.drf.permissions import IsBatchOwnerOrStaff, is_staff_or_superuser
from scraper_app.models import LatLongData, RestaurantJob, ScrapeBatch
from scraper_app.serializers.pipeline_serializers import (
    StartScrapeSerializer,
    UrlExtractionSerializer,
)
from scraper_app.views.base_task_views import check_batch_active, get_active_scraper
from scraper_app.views.base_views import BatchLookupMixin

logger = logging.getLogger("url_extractor")


class _SearchUpstreamError(RuntimeError):
    """Raised when Zomato search endpoint fails before returning a valid JSON page."""


def _is_all_locations_value(location_raw: Any, city: str = "") -> bool:
    """Explicitly detects city-wide 'All Locations' selection without substring false positives."""
    if isinstance(location_raw, dict):
        if str(location_raw.get("entity_type") or "").strip().lower() == "all":
            return True
        title = str(location_raw.get("entity_title") or location_raw.get("entity_name") or "").strip().lower()
        return title in ("all", "all locations") or title.startswith("all locations in ")
    if isinstance(location_raw, str):
        clean = location_raw.strip().lower()
        if not clean:
            return True
        city_clean = str(city or "").strip().lower()
        return clean in ("all", "all locations", f"all locations in {city_clean}") or clean.startswith("all locations in ")
    return not bool(location_raw)


class UserURLExtractor:
    """
    Isolated per-user URL Extractor.
    Executes URL discovery inside a user's dedicated worker pool using an isolated
    ZomatoScraper HTTP session (cookies, locus geofence, CSRF token) and pushes
    discovered jobs strictly through UserProducer(user_id=...).
    """

    def __init__(self, batch_id: str, user_id: Optional[Any] = None) -> None:
        self.batch_id = str(batch_id)
        self.user_id = user_id

    def run(
        self,
        city: str,
        locations_list: Optional[List[Dict[str, Any]]] = None,
        location_raw: Any = None,
        location_title: Optional[str] = None,
        max_pages: Optional[int] = None,
        push_to_queue: bool = False,
    ) -> Dict[str, Any]:
        return _execute_user_url_extraction(
            batch_id=self.batch_id,
            city=city,
            locations_list=locations_list,
            location_raw=location_raw,
            location_title=location_title,
            max_pages=max_pages,
            explicit_user_id=self.user_id,
            push_to_queue=push_to_queue,
        )


def extract_urls_from_latlongs(
    batch_id: str,
    city: str,
    locations_list: Optional[List[Dict[str, Any]]] = None,
    location_raw: Any = None,
    location_title: Optional[str] = None,
    max_pages: Optional[int] = None,
    push_to_queue: bool = False,
) -> Dict[str, Any]:
    """
    Extracts all restaurant URLs for the chosen location coordinates and persists
    each URL into 'zomato_jobs' in PostgreSQL (`stage='pending'`, `celery_task_id=''`).
    Celery Beat (`run_fair_feeder` -> Producer) handles pushing jobs from DB to Redis.
    """
    return _execute_user_url_extraction(
        batch_id=batch_id,
        city=city,
        locations_list=locations_list,
        location_raw=location_raw,
        location_title=location_title,
        max_pages=max_pages,
        push_to_queue=push_to_queue,
    )


def _execute_user_url_extraction(
    batch_id: str,
    city: str,
    locations_list: Optional[List[Dict[str, Any]]] = None,
    location_raw: Any = None,
    location_title: Optional[str] = None,
    max_pages: Optional[int] = None,
    explicit_user_id: Optional[Any] = None,
    push_to_queue: bool = False,
    mark_failed_on_error: bool = True,
) -> Dict[str, Any]:
    batch = ScrapeBatch.objects.filter(requestid=batch_id).first()
    if not batch:
        logger.error("[URL_EXTRACTOR] ScrapeBatch '%s' not found. Aborting.", batch_id)
        return {"status": "error", "message": f"Batch {batch_id} not found"}

    now_ts = timezone.now()
    startup_updates: Dict[str, Any] = {
        "status": "processing_restaurants",
        "progress": max(int(batch.progress or 0), 5),
        "started_at": batch.started_at or now_ts,
        "updated_at": now_ts,
    }
    if not str(batch.extraction_task_id or "").strip():
        startup_updates["extraction_task_id"] = "extracting"
    started_ok = (
        ScrapeBatch.objects.filter(pk=batch.pk)
        .exclude(status__in=["terminated", "failed", "completed"])
        .update(**startup_updates)
    )
    batch.refresh_from_db()
    if started_ok == 0 or batch.status in ("terminated", "failed", "completed"):
        logger.info("[URL_EXTRACTOR] Skipping startup for batch %s in terminal status '%s'.", batch_id, batch.status)
        return {
            "status": "terminated" if batch.status == "terminated" else batch.status,
            "batch_id": batch_id,
            "total_urls": RestaurantJob.objects.filter(batch=batch).count(),
            "dispatch": None,
        }

    if not locations_list:
        from scraper_app.views.producer_views import resolve_locations_list

        is_all = _is_all_locations_value(location_raw, city)
        locations_list = resolve_locations_list(city, location_raw, is_all, request_id=batch.requestid)

    loc_count = len(locations_list)
    is_all_batch = loc_count > 1 or _is_all_locations_value(location_title, city)
    logger.info(
        "[URL_EXTRACTOR] Starting URL extraction for batch %s (%s, %s)",
        batch_id,
        city,
        location_title or "Locations",
    )

    scraper = get_active_scraper()
    total_discovered_urls = 0
    terminated_mid_run = False
    upstream_errors: List[str] = []

    try:
        city_curr_data: Dict[str, Any] = {}
        try:
            city_sugs = fetch_city_html_fallback(scraper.session, city)
            if city_sugs and city_sugs[0].get("raw_suggestion"):
                city_curr_data = city_sugs[0]["raw_suggestion"]
        except Exception as city_err:
            logger.warning("[URL_EXTRACTOR] Could not pre-fetch city spatial IDs: %s", city_err)

        default_city_id = str(city_curr_data.get("cityId") or "0")
        default_place_id = str(city_curr_data.get("placeId") or "0")
        default_cell_id = str(city_curr_data.get("cellId") or "0")
        default_subzone_id = int(city_curr_data.get("deliverySubzoneId") or 0)
        city_lat = float(city_curr_data.get("latitude")) if city_curr_data.get("latitude") else None
        city_lon = float(city_curr_data.get("longitude")) if city_curr_data.get("longitude") else None

        for loc_item in locations_list:
            loc_name = loc_item.get("entity_title") or loc_item.get("entity_name") or city
            lat = loc_item.get("latitude") or city_lat
            lon = loc_item.get("longitude") or city_lon

            if lat is not None and getattr(batch, "latitude", None) is None and hasattr(batch, "latitude"):
                try:
                    batch.latitude = float(lat)
                    batch.save(update_fields=["latitude", "updated_at"])
                except Exception:
                    pass
            if lon is not None and getattr(batch, "longitude", None) is None and hasattr(batch, "longitude"):
                try:
                    batch.longitude = float(lon)
                    batch.save(update_fields=["longitude", "updated_at"])
                except Exception:
                    pass

            try:
                resolved_loc = scraper.resolve_location(city=city, lat=lat, lon=lon, location=loc_name)
            except Exception as exc:
                logger.warning("[URL_EXTRACTOR] Primary resolve_location failed for '%s': %s", loc_name, exc)
                resolved_loc = {
                    "entity_id": default_city_id,
                    "entity_type": "city",
                    "city_id": default_city_id,
                    "country_id": "1",
                    "country_name": "India",
                    "place_id": default_place_id,
                    "cell_id": default_cell_id,
                    "delivery_subzone_id": default_subzone_id,
                    "place_type": "DSZ",
                    "city_name": city,
                    "location_name": loc_name,
                    "folder_name": f"{city}_{loc_name}".lower().replace(" ", "_"),
                    "latitude": lat or city_lat or 17.3850,
                    "longitude": lon or city_lon or 78.4867,
                    "user_defined_latitude": lat or city_lat or 17.3850,
                    "user_defined_longitude": lon or city_lon or 78.4867,
                    "exact_location_url": f"{BASE_URL}/{city.lower().replace(' ', '-')}/restaurants",
                }

            if (not resolved_loc.get("place_id") or str(resolved_loc.get("place_id")) == "0") and default_place_id != "0":
                resolved_loc["place_id"] = default_place_id
            if (not resolved_loc.get("cell_id") or str(resolved_loc.get("cell_id")) == "0") and default_cell_id != "0":
                resolved_loc["cell_id"] = default_cell_id
            if (not resolved_loc.get("delivery_subzone_id") or resolved_loc.get("delivery_subzone_id") == 0) and default_subzone_id != 0:
                resolved_loc["delivery_subzone_id"] = default_subzone_id

            try:
                r_lat = resolved_loc.get("latitude") or lat
                r_lon = resolved_loc.get("longitude") or lon
                if r_lat is not None and r_lon is not None:
                    LatLongData.objects.get_or_create(
                        requestid=batch.requestid,
                        entity_title=loc_name,
                        defaults={
                            "search_query": loc_name,
                            "city": city,
                            "latitude": float(r_lat),
                            "longitude": float(r_lon),
                            "place_id": str(resolved_loc.get("place_id") or ""),
                            "cell_id": str(resolved_loc.get("cell_id") or ""),
                            "delivery_subzone_id": int(resolved_loc.get("delivery_subzone_id") or 0),
                        },
                    )
            except Exception as latlong_err:
                logger.warning("[URL_EXTRACTOR] Error recording latlong to PostgreSQL: %s", latlong_err)

            try:
                discovered = _scrape_location_coordinates(
                    scraper=scraper,
                    batch=batch,
                    resolved_loc=resolved_loc,
                    loc_name=loc_name,
                    city=city,
                    is_all_batch=is_all_batch,
                    max_pages=max_pages,
                )
                total_discovered_urls += discovered
            except _SearchUpstreamError as up_err:
                logger.warning("[URL_EXTRACTOR] Upstream failure for '%s': %s", loc_name, up_err)
                upstream_errors.append(str(up_err))

            if not check_batch_active(batch.requestid, f"URL extraction after {loc_name}"):
                terminated_mid_run = True
                break

        if terminated_mid_run or not check_batch_active(batch.requestid, "Before URL fallback"):
            scraper.close()
            ScrapeBatch.objects.filter(pk=batch.pk).update(extraction_task_id="", updated_at=timezone.now())
            return {
                "status": "terminated",
                "batch_id": batch_id,
                "total_urls": RestaurantJob.objects.filter(batch=batch).count(),
                "dispatch": None,
            }

        city_fallback_covers_scope = (loc_count <= 1) and (
            _is_all_locations_value(location_raw or location_title, city)
            or (bool(locations_list) and str(locations_list[0].get("entity_type") or "").lower() == "city")
        )
        html_fallback_ok = False
        if total_discovered_urls == 0 and (not upstream_errors or city_fallback_covers_scope):
            logger.info("[URL_EXTRACTOR] 0 restaurants discovered via API for %s. Attempting public HTML preloaded fallback...", city)
            try:
                html_resp = scraper.session.get(
                    f"{BASE_URL}/{city.lower().replace(' ', '-')}/restaurants",
                    headers={"user-agent": DEFAULT_HEADERS["user-agent"]},
                    timeout=10,
                )
                if html_resp.status_code == 200:
                    state = extract_zomato_preloaded_state(html_resp.text)
                    if state and isinstance(state, dict):
                        pages = state.get("pages", {})
                        sections = {}
                        search_dict = pages.get("search", {})
                        if isinstance(search_dict, dict):
                            for path_key, path_val in search_dict.items():
                                if isinstance(path_val, dict) and "sections" in path_val:
                                    sections = path_val["sections"]
                                    break
                        if not sections and isinstance(pages.get("restaurant"), dict):
                            sections = pages["restaurant"].get("sections", {})
                        if not sections and isinstance(pages.get("current"), dict):
                            sections = pages["current"].get("sections", {})

                        raw_res_list = sections.get("SECTION_SEARCH_RESULT") if isinstance(sections, dict) else None
                        res_list = raw_res_list if isinstance(raw_res_list, list) else []
                        seen_batch_urls = set(RestaurantJob.objects.filter(batch=batch).values_list("page_url", flat=True))
                        for item in res_list:
                            if not check_batch_active(batch.requestid, "URL extraction HTML fallback"):
                                terminated_mid_run = True
                                break
                            url = extract_restaurant_page_url(item)
                            if not url or url in seen_batch_urls:
                                continue
                            seen_batch_urls.add(url)
                            res_obj = item.get("restaurant", {}) if isinstance(item, dict) else {}
                            name = res_obj.get("name") or item.get("info", {}).get("name") or "Restaurant"
                            res_id = res_obj.get("id") or item.get("info", {}).get("resId")
                            clean_res_id = int(res_id) if res_id and str(res_id).isdigit() else None
                            RestaurantJob.objects.create(
                                batch=batch,
                                restaurant_id=clean_res_id,
                                name=name,
                                page_url=url,
                                stage="pending",
                            )
                            total_discovered_urls += 1
                        if isinstance(raw_res_list, list) and (not upstream_errors or city_fallback_covers_scope):
                            html_fallback_ok = True
            except Exception as html_err:
                logger.warning("[URL_EXTRACTOR] HTML preloaded fallback error: %s", html_err)

        scraper.close()

        if terminated_mid_run or not check_batch_active(batch.requestid, "Before extraction finalize"):
            ScrapeBatch.objects.filter(pk=batch.pk).update(extraction_task_id="", updated_at=timezone.now())
            return {
                "status": "terminated",
                "batch_id": batch_id,
                "total_urls": RestaurantJob.objects.filter(batch=batch).count(),
                "dispatch": None,
            }

        persisted_count = RestaurantJob.objects.filter(batch=batch).count()
        batch.refresh_from_db()
        batch.total_restaurants = persisted_count
        if upstream_errors and not html_fallback_ok:
            # Preserve already-discovered jobs while surfacing partial/full upstream failure for retry
            batch.save(update_fields=["total_restaurants", "updated_at"])
            raise RuntimeError(f"URL extraction upstream failed: {upstream_errors[0]}")

        batch.extraction_task_id = ""
        batch.save(update_fields=["total_restaurants", "extraction_task_id", "updated_at"])

        logger.info(
            "[URL_EXTRACTOR] Finished extraction: Discovered %d new (%d total) unique restaurant URLs for batch %s in 'zomato_jobs'",
            total_discovered_urls,
            persisted_count,
            batch_id,
        )

        if persisted_count == 0:
            from scraper_app.views.producer_views import complete_or_terminate_batch_and_advance

            complete_or_terminate_batch_and_advance(batch, status="completed", delay_seconds=1.0)
            return {
                "status": "success",
                "batch_id": batch_id,
                "total_urls": 0,
                "dispatch": {"status": "completed", "enqueued_jobs": 0},
            }

        if not push_to_queue:
            return {
                "status": "success",
                "batch_id": batch_id,
                "total_urls": total_discovered_urls,
                "dispatch": None,
            }

        from scraper_app.views.producer_views import UserProducer, push_urls_to_queue

        owner_user_id = explicit_user_id if explicit_user_id is not None else getattr(batch, "user_id", None)
        if owner_user_id is not None:
            dispatch_result = UserProducer(user_id=owner_user_id).push_urls_to_queue(request_id=batch_id, batch_id=batch_id)
        else:
            dispatch_result = push_urls_to_queue(request_id=batch_id, batch_id=batch_id)

        return {
            "status": "success",
            "batch_id": batch_id,
            "total_urls": total_discovered_urls,
            "dispatch": dispatch_result,
        }

    except Exception as exc:
        logger.error("[URL_EXTRACTOR] Error extracting URLs for batch %s: %s", batch_id, exc)
        scraper.close()
        if mark_failed_on_error:
            now_ts = timezone.now()
            ScrapeBatch.objects.filter(pk=batch.pk).exclude(
                status__in=["terminated", "failed", "completed"]
            ).update(
                status="failed",
                extraction_task_id="",
                error_message=f"URL extraction failed: {str(exc)}",
                updated_at=now_ts,
            )
            batch.refresh_from_db()
        raise exc


def _scrape_location_coordinates(
    scraper: ZomatoScraper,
    batch: ScrapeBatch,
    resolved_loc: Dict[str, Any],
    loc_name: str,
    city: str,
    is_all_batch: bool,
    max_pages: Optional[int],
) -> int:
    """Queries Zomato's search/home API and saves discovered URLs to zomato_jobs."""
    extract_url_func = extract_restaurant_page_url
    pause_check_func = check_batch_active

    c_id = str(resolved_loc.get("city_id") or resolved_loc.get("entity_id") or "0")
    dsz_id = resolved_loc.get("delivery_subzone_id") or resolved_loc.get("place_id") or 0
    c_lat = float(resolved_loc.get("latitude") or 17.3850)
    c_lon = float(resolved_loc.get("longitude") or 78.4867)
    try:
        locus_cookie = build_locus_cookie(city_id=c_id, lat=c_lat, lon=c_lon, dsz_id=dsz_id, city_name=city)
        scraper.session.cookies.set("locus", locus_cookie, domain=".zomato.com")
        scraper.session.cookies.set("fbcity", str(c_id), domain=".zomato.com")
        scraper.session.cookies.set("ltv", str(c_id), domain=".zomato.com")
        scraper.session.cookies.set("lty", "city", domain=".zomato.com")
    except Exception as locus_err:
        logger.warning("[URL_EXTRACTOR] Error setting delivery locus cookie: %s", locus_err)

    page = 1
    offset = 0
    pages_scraped = 0
    search_metadata: Optional[Dict[str, Any]] = None
    discovered_count = 0
    last_page_urls: List[str] = []
    seen_batch_urls: set = set(RestaurantJob.objects.filter(batch=batch).values_list("page_url", flat=True))

    while True:
        if not pause_check_func(batch.batch_id, f"URL extraction page {page} for {loc_name}"):
            logger.info("[URL_EXTRACTOR] Extraction stopped because batch %s was terminated.", batch.batch_id)
            return discovered_count

        if max_pages is not None and pages_scraped >= max_pages:
            break

        resp = None
        for attempt in range(1, 4):
            try:
                csrf = scraper.ensure_csrf_token()
                payload = scraper.build_restaurants_payload(
                    resolved_loc,
                    page=page,
                    offset=offset,
                    search_metadata=search_metadata,
                    context="delivery",
                )
                referer_url = resolved_loc.get("exact_location_url") or f"{BASE_URL}/{city.lower().replace(' ', '-')}/restaurants"
                if not referer_url.endswith("?category=1") and "/restaurants" in referer_url:
                    referer_url = f"{referer_url}?category=1"

                headers = {
                    "user-agent": DEFAULT_HEADERS["user-agent"],
                    "origin": BASE_URL,
                    "referer": referer_url,
                    "x-zomato-csrft": csrf,
                    "content-type": "application/json",
                }
                resp = scraper.session.post(
                    RESTAURANTS_API_URL,
                    json=payload,
                    headers=headers,
                    timeout=scraper.config.request_timeout,
                )
                if resp.status_code == 200:
                    break
                elif resp.status_code in (429, 503) and attempt < 3:
                    time.sleep(attempt * 1.0)
            except Exception as req_err:
                logger.warning("[URL_EXTRACTOR] Attempt %d error querying API for %s: %s", attempt, loc_name, req_err)
                if attempt < 3:
                    time.sleep(attempt * 0.5)

        if not resp or resp.status_code != 200:
            code = getattr(resp, "status_code", "unreachable")
            raise _SearchUpstreamError(f"Search API returned {code} on page {page} for {loc_name}")

        try:
            data = resp.json()
        except Exception as json_err:
            raise _SearchUpstreamError(f"Invalid search JSON on page {page} for {loc_name}: {json_err}") from json_err

        sections = data.get("sections", {})
        restaurants = sections.get("SECTION_SEARCH_RESULT", []) if isinstance(sections, dict) else []
        meta_info = sections.get("SECTION_SEARCH_META_INFO", {}) if isinstance(sections, dict) else {}

        if not restaurants or len(restaurants) == 0:
            logger.info("[URL_EXTRACTOR] SECTION_SEARCH_RESULT is empty on page %d for %s. Reached end of catalog.", page, loc_name)
            break

        current_page_urls = []
        for item in restaurants:
            url = extract_url_func(item)
            if not url:
                continue

            current_page_urls.append(url)
            if url in seen_batch_urls:
                continue
            seen_batch_urls.add(url)

            res_obj = item.get("info", {}) or item.get("restaurant", {})
            name = res_obj.get("name") or "Restaurant"
            res_id = res_obj.get("resId") or res_obj.get("id")
            clean_res_id = int(res_id) if res_id and str(res_id).isdigit() else None

            RestaurantJob.objects.create(
                batch=batch,
                restaurant_id=clean_res_id,
                name=name,
                page_url=url,
                stage="pending",
            )
            discovered_count += 1

        batch.total_restaurants = RestaurantJob.objects.filter(batch=batch).count()
        batch.save(update_fields=["total_restaurants", "updated_at"])

        if current_page_urls and current_page_urls == last_page_urls:
            logger.info("[URL_EXTRACTOR] Page %d returned identical items as previous page. Stopping pagination.", page)
            break
        last_page_urls = current_page_urls

        search_metadata = meta_info.get("searchMetaData") if isinstance(meta_info, dict) else {}
        if not isinstance(search_metadata, dict):
            search_metadata = {}

        has_more = meta_info.get("hasMore")
        if has_more is None:
            has_more = search_metadata.get("hasMore")

        if has_more is False:
            logger.info("[URL_EXTRACTOR] hasMore is False on page %d for %s. Reached end of catalog.", page, loc_name)
            break

        next_offset = None
        postback = search_metadata.get("postbackParams")
        if isinstance(postback, str):
            try:
                pb = json.loads(postback)
                if isinstance(pb, dict) and isinstance(pb.get("solr_offset"), int):
                    next_offset = pb["solr_offset"]
            except Exception:
                pass
        elif isinstance(postback, dict) and isinstance(postback.get("solr_offset"), int):
            next_offset = postback["solr_offset"]

        if next_offset is not None and next_offset > offset:
            offset = next_offset
        else:
            offset += 12

        page += 1
        pages_scraped += 1
        time.sleep(0.4)

    return discovered_count


extract_location_urls_task = extract_urls_from_latlongs


class StartScrapeAPIView(generics.CreateAPIView):
    """
    DRF CreateAPIView for dispatching a new extraction request.
    Validates incoming scrape parameters and creates a ScrapeBatch + initial task via UserProducer.
    """

    serializer_class = StartScrapeSerializer
    permission_classes = [permissions.IsAuthenticated]

    def create(self, request, *args, **kwargs) -> Response:
        from scraper_app.views.producer_views import UserProducer

        serializer = self.get_serializer(data=request.data)
        if not serializer.is_valid():
            msg = "Please provide either a city/location or a Zomato restaurant URL."
            if isinstance(serializer.errors, dict) and serializer.errors:
                first_err = next(iter(serializer.errors.values()))
                if isinstance(first_err, list) and first_err:
                    msg = str(first_err[0])
            return Response({"status": "error", "message": msg}, status=status.HTTP_400_BAD_REQUEST)

        data = serializer.validated_data
        producer = UserProducer(user=request.user)
        result = producer.dispatch_scrape_request(
            city=data["city"],
            location_raw=data["location"],
            selected_fields=data["selected_fields"],
            force_refresh=True,
            max_pages=data["max_pages"],
            restaurant_url=data["restaurant_url"],
            clear_queue=data["clear_queue"],
            request_id=data["resolved_request_id"],
            user=request.user,
        )
        status_code = result.pop("status_code", 200)
        return Response(result, status=status_code)


class ExtractUrlsAPIView(BatchLookupMixin, APIView):
    """
    DRF APIView for executing URL extraction cleanly into 'zomato_jobs'.
    Given a ScrapeBatch request_id (or chosen city/location), runs UserURLExtractor
    to discover restaurant URLs and save pending RestaurantJob rows into PostgreSQL.
    """

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def post(self, request) -> Response:
        from scraper_app.views.producer_views import resolve_locations_list

        serializer = UrlExtractionSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data

        batch = None
        req_id = data["resolved_request_id"]
        if req_id:
            batch = self.get_authorized_batch(request, req_id)

        city = str(data.get("city") or (batch.city if batch else "")).strip()
        location_raw = data.get("location")
        if not batch:
            loc_title = (
                location_raw.get("entity_title") or location_raw.get("entity_name")
                if isinstance(location_raw, dict)
                else str(location_raw or city)
            )
            batch = ScrapeBatch.objects.create(
                user=request.user,
                city=city or "Unknown",
                location=loc_title or city or "All Locations",
                fields=data.get("selected_fields") or [],
                status="processing_restaurants",
            )

        effective_location = location_raw if location_raw not in (None, "") else batch.location
        is_all = _is_all_locations_value(effective_location, batch.city)

        locations_list = resolve_locations_list(
            city=batch.city,
            location_raw=effective_location,
            is_all_locations=is_all,
            request_id=batch.requestid,
        )
        if not locations_list:
            qs = LatLongData.objects.filter(requestid=batch.requestid).exclude(entity_type="all")
            if not is_staff_or_superuser(request.user):
                qs = qs.filter(user=request.user)
            locations_list = list(
                qs.values(
                    "entity_id",
                    "entity_type",
                    "entity_title",
                    "entity_name",
                    "latitude",
                    "longitude",
                    "place_id",
                    "cell_id",
                    "delivery_subzone_id",
                )
            )

        extractor = UserURLExtractor(batch_id=str(batch.requestid), user_id=batch.user_id or request.user.id)
        result = extractor.run(
            city=batch.city,
            locations_list=locations_list,
            location_raw=effective_location,
            location_title=batch.location,
            max_pages=data.get("max_pages"),
            push_to_queue=data.get("push_to_queue", False),
        )

        pending_jobs_count = RestaurantJob.objects.filter(batch=batch, stage="pending").count()
        return Response(
            {
                "status": result.get("status", "success"),
                "batch_id": str(batch.requestid),
                "request_id": str(batch.requestid),
                "total_urls": result.get("total_urls", pending_jobs_count),
                "pending_jobs_in_db": pending_jobs_count,
                "pushed_to_queue": bool(data.get("push_to_queue", False)),
                "dispatch": result.get("dispatch"),
            },
            status=status.HTTP_200_OK,
        )


start_scrape_api = StartScrapeAPIView.as_view()
extract_urls_api = ExtractUrlsAPIView.as_view()
