"""
views/restaurant_views.py
Contains Restaurant Extraction logic (`extract_restaurant_details`, `process_restaurant_pipeline_job`)
delegating to `BaseTask`, plus the DRF `RestaurantExtractAPIView` for single-restaurant task execution/testing.
"""

import logging
import re
import time
from typing import Any, Dict, Optional, Tuple
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from config import BASE_URL, DEFAULT_HEADERS, RESTAURANT_DETAILS_API_URL
from scraper import ZomatoScraper
from scraper_app.drf.permissions import IsBatchOwnerOrStaff
from scraper_app.models import RestaurantJob, ScrapeBatch
from scraper_app.views.base_task_views import (
    RestaurantPipelineOrchestrator,
    extract_zomato_preloaded_state,
    get_active_scraper,
)
from scraper_app.views.base_views import BatchLookupMixin

logger = logging.getLogger("restaurant_extractor")


def extract_restaurant_details(
    restaurant_url: str,
    scraper: Optional[ZomatoScraper] = None,
    max_retries: int = 3,
) -> Tuple[Optional[Dict[str, Any]], Optional[int], str]:
    """
    Extracts raw restaurant details via RESTAURANT_DETAILS_API_URL, falling back to
    preloaded HTML state if the API fails or returns empty.
    """
    if scraper is None:
        scraper = get_active_scraper()

    clean_path = str(restaurant_url or "").strip()
    clean_path = re.sub(r"^https?://[^/]+", "", clean_path)
    if not clean_path.startswith("/"):
        clean_path = f"/{clean_path}"

    restaurant_details_raw: Optional[Dict[str, Any]] = None
    csrf = scraper.ensure_csrf_token()
    headers = dict(DEFAULT_HEADERS)
    headers["x-zomato-csrft"] = csrf
    headers["referer"] = f"{BASE_URL}{clean_path}"

    for attempt in range(1, max_retries + 1):
        try:
            resp = scraper.session.get(
                RESTAURANT_DETAILS_API_URL,
                params={"page_url": clean_path, "location": "", "isMobile": 0},
                headers=headers,
                timeout=scraper.config.request_timeout,
            )
            if resp.status_code == 200:
                try:
                    parsed_json = resp.json()
                    if isinstance(parsed_json, dict) and parsed_json:
                        restaurant_details_raw = parsed_json
                        break
                except Exception:
                    pass
            elif resp.status_code == 401 and attempt < max_retries:
                scraper.warm_session(force=True)
                headers["x-zomato-csrft"] = scraper.ensure_csrf_token(force_refresh=True)
            time.sleep(attempt * 0.5)
        except Exception as req_err:
            logger.warning("[RESTAURANT_EXTRACTOR] Attempt %d details error for %s: %s", attempt, clean_path, req_err)
            time.sleep(attempt * 0.5)

    if not restaurant_details_raw:
        try:
            html_resp = scraper.session.get(f"{BASE_URL}{clean_path}", headers=DEFAULT_HEADERS, timeout=10)
            if html_resp.status_code == 200:
                st = extract_zomato_preloaded_state(html_resp.text)
                if st:
                    pages = st.get("pages", {})
                    rest_dict = pages.get("restaurant", {})
                    current = pages.get("current", {})

                    sections = {}
                    res_id_found = None
                    if isinstance(rest_dict, dict):
                        for rk, rv in rest_dict.items():
                            if isinstance(rv, dict) and "sections" in rv:
                                sections = rv["sections"]
                                res_id_found = rk
                                break
                        if not sections:
                            for rk, rv in rest_dict.items():
                                if isinstance(rv, dict):
                                    sections = rv
                                    res_id_found = rk
                                    break

                    found_id = None
                    if res_id_found and str(res_id_found).isdigit():
                        found_id = int(res_id_found)
                    elif current.get("resId") and str(current.get("resId")).isdigit():
                        found_id = int(current["resId"])

                    res_title = ""
                    if isinstance(sections.get("SECTION_BASIC_INFO"), dict):
                        res_title = sections["SECTION_BASIC_INFO"].get("name") or ""
                    if not res_title and current.get("pageTitle"):
                        res_title = current["pageTitle"].split(",")[0].strip()
                    if not res_title and current.get("title") and current.get("title") != "Order Online":
                        res_title = current["title"]

                    page_info_dict = dict(current) if isinstance(current, dict) else {}
                    if res_title:
                        page_info_dict["name"] = res_title
                    if found_id:
                        page_info_dict["resId"] = found_id

                    if sections or current:
                        restaurant_details_raw = {
                            "page_data": {"sections": sections},
                            "page_info": page_info_dict,
                            "sections": sections,
                        }
        except Exception as html_err:
            logger.warning("[RESTAURANT_EXTRACTOR] HTML fallback failed for %s: %s", clean_path, html_err)

    if not restaurant_details_raw:
        return None, None, ""

    page_info = restaurant_details_raw.get("page_info", {}) if isinstance(restaurant_details_raw.get("page_info"), dict) else {}
    sections = (
        restaurant_details_raw.get("page_data", {}).get("sections", {})
        if isinstance(restaurant_details_raw.get("page_data"), dict)
        else restaurant_details_raw.get("sections", {})
    )
    basic_info = sections.get("SECTION_BASIC_INFO", {}) if isinstance(sections, dict) else {}

    raw_id = (
        basic_info.get("res_id")
        or page_info.get("resId")
        or (restaurant_details_raw.get("info", {}).get("resId") if isinstance(restaurant_details_raw.get("info"), dict) else None)
    )
    restaurant_id: Optional[int] = int(raw_id) if raw_id and str(raw_id).isdigit() else None
    res_name = basic_info.get("name") or page_info.get("name") or ""
    if res_name.strip().lower() == "restaurant":
        res_name = ""

    return restaurant_details_raw, restaurant_id, res_name


def process_restaurant_pipeline_job(
    batch_id: str,
    job_record_id: int,
    restaurant_url: str,
    name: str = "",
    city: str = "",
    location: str = "",
    max_review_pages: Optional[int] = 10,
    resume_stage: Optional[str] = None,
    retry: Optional[Any] = None,
) -> Dict[str, Any]:
    """Executes a single restaurant job via `RestaurantPipelineOrchestrator`."""
    orchestrator = RestaurantPipelineOrchestrator(scraper_factory=get_active_scraper)
    return orchestrator.execute(
        batch_id=batch_id,
        job_record_id=job_record_id,
        restaurant_url=restaurant_url,
        name=name,
        city=city,
        location=location,
        max_review_pages=max_review_pages,
        resume_stage=resume_stage,
    )


class RestaurantTaskExecuteAPIView(BatchLookupMixin, APIView):
    """DRF APIView triggering BaseTask execution for a specific RestaurantJob ID."""

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def post(self, request, job_id: int) -> Response:
        job_record = RestaurantJob.objects.select_related("batch").filter(id=job_id).first()
        if not job_record:
            return Response({"status": "error", "message": f"Job {job_id} not found"}, status=status.HTTP_404_NOT_FOUND)
        self.check_object_permissions(request, job_record.batch)

        res = process_restaurant_pipeline_job(
            batch_id=str(job_record.batch.requestid),
            job_record_id=job_record.id,
            restaurant_url=job_record.page_url,
            name=job_record.name,
            city=job_record.batch.city,
            location=job_record.batch.location,
        )
        return Response(res)


restaurant_task_execute_api = RestaurantTaskExecuteAPIView.as_view()
