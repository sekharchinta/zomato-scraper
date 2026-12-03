"""
views/review_views.py
Contains Review Extraction logic (`generate_review_api_urls`, `extract_restaurant_reviews`)
plus the DRF `ReviewTaskExecuteAPIView` endpoint for extracting reviews via BaseTask.
"""

import logging
import re
import time
from typing import Any, Dict, List, Optional
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from config import BASE_URL, DEFAULT_HEADERS, RESTAURANT_DETAILS_API_URL, REVIEWS_API_URL
from scraper import ZomatoScraper
from scraper_app.drf.permissions import IsBatchOwnerOrStaff
from scraper_app.models import RestaurantJob
from scraper_app.views.base_task_views import (
    RestaurantReviewsTask,
    check_batch_active,
    extract_zomato_preloaded_state,
    get_active_scraper,
)
from scraper_app.views.base_views import BatchLookupMixin

logger = logging.getLogger("review_extractor")


def generate_review_api_urls(
    restaurant_id: int,
    page_url: str,
    page: int = 1,
    sort: str = "dd",
    filter_type: str = "reviews-dining",
) -> Dict[str, Any]:
    """Generates review API URLs and query parameters for a restaurant."""
    clean_url = str(page_url or "").strip()
    clean_url = re.sub(r"^https?://[^/]+", "", clean_url)
    if clean_url and not clean_url.startswith("/"):
        clean_url = f"/{clean_url}"
    clean_base = re.sub(r"/(?:info|order|photos|menu|reviews)/?$", "", clean_url)
    reviews_path = f"{clean_base}/reviews"

    return {
        "res_id": int(restaurant_id),
        "clean_base": clean_base,
        "reviews_path": reviews_path,
        "load_more_url": REVIEWS_API_URL,
        "load_more_params": {
            "res_id": int(restaurant_id),
            "page": page,
            "sort": sort,
            "filter": filter_type,
        },
        "get_page_url": RESTAURANT_DETAILS_API_URL,
        "get_page_params": {
            "page_url": f"{reviews_path}?page={page}",
            "location": "",
            "isMobile": 0,
        },
        "html_url": f"{BASE_URL}{reviews_path}?page={page}",
        "referer": f"{BASE_URL}{reviews_path}",
    }


def extract_restaurant_reviews(
    restaurant_id: int,
    page_url: str,
    max_review_pages: Optional[int] = 10,
    scraper: Optional[ZomatoScraper] = None,
    batch_requestid: Optional[Any] = None,
    job_record: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """Extracts customer reviews across pages via REVIEWS_API_URL with HTML fallback."""
    if not restaurant_id or (max_review_pages is not None and max_review_pages <= 0):
        return []

    if scraper is None:
        scraper = get_active_scraper()

    clean_path = str(page_url or "").strip()
    clean_path = re.sub(r"^https?://[^/]+", "", clean_path)
    if not clean_path.startswith("/"):
        clean_path = f"/{clean_path}"

    review_urls_info = generate_review_api_urls(restaurant_id=restaurant_id, page_url=clean_path)
    reviews_list: List[Dict[str, Any]] = []
    rev_page = 1
    limit_pages = max_review_pages or 10

    while rev_page <= limit_pages:
        if batch_requestid and not check_batch_active(batch_requestid, f"Reviews page {rev_page} for {clean_path}"):
            break

        rev_resp = None
        params = {
            "res_id": restaurant_id,
            "page": rev_page,
            "sort": "dd",
            "filter": "reviews-dining",
        }
        csrf = scraper.ensure_csrf_token()
        rev_headers = {
            "user-agent": DEFAULT_HEADERS["user-agent"],
            "referer": review_urls_info.get("referer", BASE_URL),
            "x-zomato-csrft": csrf,
        }

        for att in range(1, 3):
            try:
                rev_resp = scraper.session.get(
                    REVIEWS_API_URL,
                    params=params,
                    headers=rev_headers,
                    timeout=scraper.config.request_timeout,
                )
                if rev_resp.status_code == 200:
                    break
                time.sleep(att * 0.5)
            except Exception:
                time.sleep(0.5)

        page_reviews = []
        if rev_resp and rev_resp.status_code == 200:
            try:
                rev_data = rev_resp.json()
                if isinstance(rev_data, dict):
                    entities = rev_data.get("entities", {})
                    if isinstance(entities, dict) and "REVIEWS" in entities:
                        for r_id, r_body in entities["REVIEWS"].items():
                            if isinstance(r_body, dict):
                                page_reviews.append(r_body)
                    elif "reviews" in rev_data and isinstance(rev_data["reviews"], list):
                        page_reviews = rev_data["reviews"]
            except Exception:
                pass

        if not page_reviews and rev_page == 1 and review_urls_info.get("clean_base"):
            try:
                rev_html_url = f"{BASE_URL}{review_urls_info['clean_base']}/reviews?page={rev_page}"
                html_resp = scraper.session.get(rev_html_url, headers=rev_headers, timeout=scraper.config.request_timeout)
                if html_resp.status_code == 200:
                    st = extract_zomato_preloaded_state(html_resp.text)
                    if st and isinstance(st, dict):
                        entities = st.get("entities", {})
                        if isinstance(entities, dict) and "REVIEWS" in entities:
                            for r_id, r_body in entities["REVIEWS"].items():
                                if isinstance(r_body, dict):
                                    page_reviews.append(r_body)
            except Exception as h_err:
                logger.warning("[REVIEW_EXTRACTOR] HTML reviews fallback error for %s: %s", clean_path, h_err)

        if not page_reviews:
            break

        reviews_list.extend(page_reviews)
        if job_record:
            job_record.last_review_page = rev_page
            job_record.total_review_pages = rev_page
            job_record.save(update_fields=["last_review_page", "total_review_pages", "updated_at"])

        rev_page += 1
        time.sleep(1.0)

    return reviews_list


class ReviewTaskExecuteAPIView(BatchLookupMixin, APIView):
    """DRF APIView running RestaurantReviewsTask for an existing RestaurantJob."""

    permission_classes = [permissions.IsAuthenticated, IsBatchOwnerOrStaff]

    def post(self, request, job_id: int) -> Response:
        job_record = RestaurantJob.objects.select_related("batch").filter(id=job_id).first()
        if not job_record:
            return Response({"status": "error", "message": f"Job {job_id} not found"}, status=status.HTTP_404_NOT_FOUND)
        self.check_object_permissions(request, job_record.batch)

        task = RestaurantReviewsTask()
        scraper = task.acquire_scraper()
        try:
            job_record.refresh_from_db()
        except RestaurantJob.DoesNotExist:
            return Response({"status": "error", "message": f"Job {job_id} not found"}, status=status.HTTP_404_NOT_FOUND)
        clean_path = task.normalize_url_path(job_record.page_url)
        if job_record.stage in ("completed", "failed_all_retries", "terminated"):
            # Do not mutate settled jobs back into processing_reviews during ad-hoc review probes
            reviews = extract_restaurant_reviews(
                restaurant_id=job_record.restaurant_id,
                page_url=clean_path,
                scraper=scraper,
                batch_requestid=job_record.batch.requestid,
            )
            return Response({"status": "success", "job_id": job_record.id, "reviews_count": len(reviews)})

        res = task.execute(
            batch=job_record.batch,
            job_record=job_record,
            clean_path=clean_path,
            restaurant_id=job_record.restaurant_id,
            scraper=scraper,
        )
        final_status = "success" if res.get("skipped") and res.get("status") == "completed" else res["status"]
        return Response({"status": final_status, "job_id": job_record.id, "reviews_count": len(res["reviews"])})


review_task_execute_api = ReviewTaskExecuteAPIView.as_view()
