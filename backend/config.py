"""
Configuration settings for Zomato API Scraper.
Handles environment variables (.env), defaults, API endpoints, and directory paths.
"""

import os
from pathlib import Path
from typing import Any, Dict, Optional

BASE_DIR = Path(__file__).resolve().parent
ROOT_DIR = BASE_DIR.parent

# Zomato API Endpoints
BASE_URL = "https://www.zomato.com"
LOCATION_SEARCH_API_URL = "https://www.zomato.com/webroutes/location/search"
LOCATION_GET_API_URL = "https://www.zomato.com/webroutes/location/get"
SEARCH_API_URL = "https://www.zomato.com/webapi/searchapi.php"
CSRF_API_URL = "https://www.zomato.com/webroutes/auth/csrf"
RESTAURANTS_API_URL = "https://www.zomato.com/webroutes/search/home"
RESTAURANT_DETAILS_API_URL = "https://www.zomato.com/webroutes/getPage"
REVIEWS_API_URL = "https://www.zomato.com/webroutes/reviews/loadMore"

# Single Celery/Redis Queue Name
SINGLE_QUEUE_NAME = "zomato"

# Request Delays
DEFAULT_REQUEST_DELAY = 0.4
REVIEWS_REQUEST_DELAY = 1.0

# Pagination defaults
START_PAGE = 1
START_OFFSET = 0
PAGE_INCREMENT = 1
OFFSET_INCREMENT = 12

DEFAULT_HEADERS = {
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "accept": "*/*",
    "accept-language": "en-GB,en-US;q=0.9,en;q=0.8",
    "origin": BASE_URL,
    "referer": BASE_URL + "/",
    "sec-ch-ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
}


def load_env(env_path: Optional[Path] = None) -> Dict[str, str]:
    """Parse .env file into key-value pairs without requiring external libraries."""
    if env_path is None:
        env_path = ROOT_DIR / ".env" if (ROOT_DIR / ".env").exists() else BASE_DIR / ".env"

    env_vars: Dict[str, str] = {}
    if not env_path.exists():
        return env_vars

    with env_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip("\"'")
            env_vars[key] = val
            os.environ[key] = val
    return env_vars


class Config:
    """Consolidated runtime configuration for ZomatoScraper."""

    def __init__(self, env_path: Path = BASE_DIR / ".env", **_: Any) -> None:
        env = load_env(env_path)

        self.city: str = os.getenv("CITY") or env.get("CITY") or env.get("SEARCH_QUERY") or "Hyderabad"
        raw_lat = os.getenv("LATITUDE") or env.get("LATITUDE")
        self.latitude: Optional[float] = float(raw_lat) if raw_lat else None
        raw_lon = os.getenv("LONGITUDE") or env.get("LONGITUDE")
        self.longitude: Optional[float] = float(raw_lon) if raw_lon else None

        self.start_page: int = int(os.getenv("START_PAGE") or env.get("START_PAGE") or START_PAGE)
        self.start_offset: int = int(os.getenv("START_OFFSET") or env.get("START_OFFSET") or START_OFFSET)
        self.page_increment: int = PAGE_INCREMENT
        self.offset_increment: int = OFFSET_INCREMENT

        raw_max = os.getenv("MAX_PAGES") or env.get("MAX_PAGES")
        self.max_pages: Optional[int] = int(raw_max) if raw_max and int(raw_max) > 0 else None

        self.request_timeout: int = int(os.getenv("REQUEST_TIMEOUT") or env.get("REQUEST_TIMEOUT") or 30)
        self.request_delay: float = float(os.getenv("REQUEST_DELAY") or env.get("REQUEST_DELAY") or DEFAULT_REQUEST_DELAY)
        self.reviews_request_delay: float = float(os.getenv("REVIEWS_REQUEST_DELAY") or env.get("REVIEWS_REQUEST_DELAY") or REVIEWS_REQUEST_DELAY)
        raw_mrp = os.getenv("MAX_REVIEW_PAGES") or env.get("MAX_REVIEW_PAGES")
        self.max_review_pages: Optional[int] = int(raw_mrp) if raw_mrp and str(raw_mrp).isdigit() else None

        self.zomato_csrf: str = os.getenv("ZOMATO_CSRF") or env.get("ZOMATO_CSRF") or ""
        self.zomato_cookie: str = os.getenv("ZOMATO_COOKIE") or env.get("ZOMATO_COOKIE") or ""
        self.single_queue_name: str = os.getenv("SINGLE_QUEUE_NAME") or env.get("SINGLE_QUEUE_NAME") or SINGLE_QUEUE_NAME
