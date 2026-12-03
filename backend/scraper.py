"""
Core Zomato HTTP / HTML Scraper Utilities (`ZomatoScraper`, location discovery,
cookie/CSRF session warming, restaurant URL extraction, and payload builders).
All scraped persistence goes directly to PostgreSQL via Django models.
"""

from difflib import SequenceMatcher
import json
import logging
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import requests

from config import (
    BASE_URL,
    CSRF_API_URL,
    DEFAULT_HEADERS,
    LOCATION_GET_API_URL,
    LOCATION_SEARCH_API_URL,
    Config,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("zomato_scraper")

CITY_URL_ALIASES = {
    "bengaluru": "bangalore",
    "bombay": "mumbai",
    "calcutta": "kolkata",
    "madras": "chennai",
    "cochin": "kochi",
    "trivandrum": "thiruvananthapuram",
    "gurgaon": "ncr",
    "noida": "ncr",
}


def slugify(text: str) -> str:
    """Converts a text string into a lowercase snake_case slug."""
    cleaned = re.sub(r"[^\w\s-]", "", str(text))
    return re.sub(r"[\s_-]+", "_", cleaned).strip("_").lower()


def extract_zomato_preloaded_state(html_text: str) -> Optional[Dict[str, Any]]:
    """Extracts window.__PRELOADED_STATE__ or __NEXT_DATA__ JSON from Zomato HTML pages."""
    if not html_text:
        return None

    m1 = re.search(r'window\.__PRELOADED_STATE__\s*=\s*JSON\.parse\((.*?)\);', html_text, re.DOTALL)
    if m1:
        try:
            val = json.loads(m1.group(1).strip())
            return json.loads(val) if isinstance(val, str) else val
        except Exception:
            pass

    m2 = re.search(r'window\.__PRELOADED_STATE__\s*=\s*(\{.*?\});\s*(?:window\.|<\/script>)', html_text, re.DOTALL)
    if m2:
        try:
            return json.loads(m2.group(1))
        except Exception:
            pass

    m3 = re.search(r'<script[^>]*id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', html_text, re.DOTALL)
    if m3:
        try:
            return json.loads(m3.group(1))
        except Exception:
            pass

    return None


def fetch_city_html_fallback(
    session: Optional[requests.Session],
    city_query: str,
    timeout: int = 10,
) -> List[Dict[str, Any]]:
    """Fetches public Zomato city HTML and extracts coordinates + subzones from preloaded state."""
    clean_city = re.sub(r"[^\w\s-]", "", str(city_query)).strip()
    if not clean_city:
        return []

    base_slug = clean_city.replace(" ", "-").lower()
    slug_candidates = [base_slug]
    if base_slug in CITY_URL_ALIASES and CITY_URL_ALIASES[base_slug] not in slug_candidates:
        slug_candidates.insert(0, CITY_URL_ALIASES[base_slug])

    req_session = session or requests.Session()
    for cookie_name in ("fbcity", "locus", "ltv", "lty"):
        req_session.cookies.pop(cookie_name, None)

    for slug in slug_candidates:
        url = f"{BASE_URL}/{slug}"
        headers = dict(DEFAULT_HEADERS)
        headers["referer"] = BASE_URL + "/"
        try:
            resp = req_session.get(url, headers=headers, timeout=timeout)
            if resp.status_code != 200:
                continue
            st = extract_zomato_preloaded_state(resp.text)
            if not st:
                continue

            curr = st.get("location", {}).get("currentLocation", {})
            lat = curr.get("latitude") or curr.get("userDefinedLatitude")
            lon = curr.get("longitude") or curr.get("userDefinedLongitude")
            city_name = curr.get("cityName") or curr.get("entityName") or clean_city.title()
            entity_id = curr.get("cityId") or curr.get("entityId") or 0

            suggestions: List[Dict[str, Any]] = []
            if lat is not None and lon is not None:
                try:
                    suggestions.append({
                        "entity_id": entity_id,
                        "entity_type": "city",
                        "entity_title": city_name,
                        "entity_name": f"{city_name}, India",
                        "latitude": float(lat),
                        "longitude": float(lon),
                        "raw_suggestion": curr,
                    })
                except (ValueError, TypeError):
                    pass

            search_pages = st.get("pages", {}).get("search", {})
            for page_data in search_pages.values():
                if not isinstance(page_data, dict):
                    continue
                magic = page_data.get("sections", {}).get("SECTION_CITY_MAGIC_LINKS", {})
                for g in magic.get("groupCityData", {}).get("groupData", []):
                    name = str(g.get("name", "")).strip()
                    if name:
                        suggestions.append({
                            "entity_id": 0,
                            "entity_type": "subzone",
                            "entity_title": name,
                            "entity_name": f"{name}, {city_name}",
                            "latitude": float(lat) if lat else None,
                            "longitude": float(lon) if lon else None,
                            "raw_suggestion": g,
                        })

            if suggestions:
                return suggestions
        except Exception as exc:
            logger.warning("HTML fallback request failed for '%s' (url=%s): %s", city_query, url, exc)

    return []


def extract_latlums_from_suggestion(suggestion: Dict[str, Any]) -> Tuple[Optional[float], Optional[float]]:
    """Extracts latitude and longitude from a location suggestion item."""
    lat = suggestion.get("entity_latitude")
    if lat is None or lat == 0:
        place = suggestion.get("place")
        if isinstance(place, dict):
            lat = place.get("latitude")

    lon = suggestion.get("entity_longitude")
    if lon is None or lon == 0:
        place = suggestion.get("place")
        if isinstance(place, dict):
            lon = place.get("longitude")

    try:
        return (
            float(lat) if lat is not None else None,
            float(lon) if lon is not None else None,
        )
    except (TypeError, ValueError):
        return None, None


def score_suggestion_proximity(query: str, suggestion: Dict[str, Any]) -> float:
    """Scores how closely a suggestion matches the search keyword."""
    q = query.strip().lower()
    title = str(suggestion.get("entity_title") or suggestion.get("display_title") or "").strip().lower()
    name = str(suggestion.get("entity_name") or "").strip().lower()
    etype = str(suggestion.get("entity_type") or "").strip().lower()
    ltype = str(suggestion.get("location_type") or "").strip().lower()

    name_parts = [p.strip().lower() for p in name.split(",") if p.strip()]
    admin_parts = name_parts[1:] if len(name_parts) > 1 else []
    score = max(SequenceMatcher(None, q, title).ratio(), SequenceMatcher(None, q, name).ratio())

    if title == q:
        score += 1.0
    elif any(p == q or p == f"new {q}" or p == f"{q} ncr" for p in admin_parts):
        score += 0.8
    elif title.startswith(q) or q.startswith(title):
        score += 0.3

    if etype == "city" or ltype == "geocode":
        score += 0.5
    elif etype == "delivery_subzone":
        score += 0.15

    street_words = [" rd", " road", " school", " hospital", " eye ", " expressway", " expy", " highway", " building"]
    if any(k in title for k in street_words) and not any(k in q for k in ["rd", "road", "school", "hospital", "expressway"]):
        score -= 0.4

    return score


def find_nearest_suggestion(query: str, suggestions: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Finds the suggestion with the nearest keyword match to the user's input."""
    valid_suggestions = [s for s in suggestions if extract_latlums_from_suggestion(s)[0] is not None]
    if not valid_suggestions:
        raise ValueError(f"No suggestions with valid coordinates found for query: '{query}'")
    return max(valid_suggestions, key=lambda s: score_suggestion_proximity(query, s))


def extract_restaurant_page_url(item_or_doc: Dict[str, Any]) -> Optional[str]:
    """Extracts the relative restaurant page_url path (e.g. '/hyderabad/exotica/info')."""
    if not isinstance(item_or_doc, dict):
        return None

    def _clean(raw_url: str) -> str:
        url = re.sub(r"^https?://[^/]+", "", raw_url.strip())
        return url if url.startswith("/") else f"/{url}"

    for field in ("page_url", "url"):
        val = item_or_doc.get(field)
        if isinstance(val, str) and val.strip():
            return _clean(val)

    raw_data = item_or_doc.get("raw_data")
    target = raw_data if isinstance(raw_data, dict) else item_or_doc

    for parent_key in ("cardAction",):
        parent = target.get(parent_key)
        if isinstance(parent, dict) and isinstance(parent.get("clickUrl"), str) and parent["clickUrl"].strip():
            return _clean(parent["clickUrl"])

    order = target.get("order")
    if isinstance(order, dict) and isinstance(order.get("actionInfo"), dict):
        click_url = order["actionInfo"].get("clickUrl")
        if isinstance(click_url, str) and click_url.strip():
            return _clean(click_url)

    info = target.get("info")
    if isinstance(info, dict):
        for k in ("o2Url", "clickUrl", "url", "orderUrl"):
            val = info.get(k)
            if isinstance(val, str) and val.strip():
                return _clean(val)

    return None


def build_locus_cookie(city_id: Any, lat: float, lon: float, dsz_id: Any, city_name: str) -> str:
    """Constructs the URL-encoded locus cookie required for Zomato delivery searches."""
    clean_city_id = int(city_id) if str(city_id).isdigit() else 0
    clean_dsz_id = int(dsz_id) if str(dsz_id).isdigit() else 0
    locus_dict = {
        "addressId": 0,
        "lat": float(lat),
        "lng": float(lon),
        "cityId": clean_city_id,
        "ltv": clean_city_id,
        "lty": "city",
        "fetchFromGoogle": False,
        "dszId": clean_dsz_id,
        "fen": f"{city_name}, India",
    }
    return quote(json.dumps(locus_dict, separators=(",", ":")))


class ZomatoScraper:
    """HTTP session manager for Zomato location discovery, CSRF refresh, and search payloads."""

    def __init__(self, config: Optional[Config] = None) -> None:
        self.config = config or Config()
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        self.csrf_token: Optional[str] = None
        if self.config.zomato_cookie:
            self.session.headers["cookie"] = self.config.zomato_cookie

    def close(self) -> None:
        try:
            self.session.close()
        except Exception:
            pass

    def __enter__(self) -> "ZomatoScraper":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def warm_session(self, force: bool = False) -> None:
        """Visits BASE_URL to acquire Akamai / session cookies."""
        if not force and self.session.cookies.get("ak_bmsc"):
            return
        try:
            logger.info("Warming session via base URL %s to acquire Akamai cookies...", BASE_URL)
            self.session.headers.update(DEFAULT_HEADERS)
            self.session.get(BASE_URL, timeout=self.config.request_timeout)
            if self.session.cookies.get("csrf"):
                self.csrf_token = self.session.cookies.get("csrf")
        except Exception as exc:
            logger.warning("Session warm attempt encountered error: %s", exc)

    def ensure_csrf_token(self, force_refresh: bool = False) -> str:
        """Obtains a valid CSRF token from session cookies, API, or config override."""
        if not force_refresh:
            if self.config.zomato_csrf:
                self.csrf_token = self.config.zomato_csrf
                return self.csrf_token
            cookie_csrf = self.session.cookies.get("csrf")
            if cookie_csrf:
                self.csrf_token = cookie_csrf
                return self.csrf_token

        self.session.headers.setdefault("user-agent", DEFAULT_HEADERS["user-agent"])
        self.session.headers.setdefault("sec-ch-ua-platform", DEFAULT_HEADERS.get("sec-ch-ua-platform", '"Windows"'))

        try:
            resp = self.session.get(CSRF_API_URL, timeout=self.config.request_timeout)
            if resp.status_code == 200:
                self.csrf_token = resp.json().get("csrf") or self.session.cookies.get("csrf")
                if self.csrf_token:
                    return self.csrf_token
        except Exception as exc:
            logger.warning("Failed to fetch CSRF from endpoint: %s", exc)

        try:
            self.session.get(BASE_URL, timeout=self.config.request_timeout)
            self.csrf_token = self.session.cookies.get("csrf")
            if self.csrf_token:
                return self.csrf_token
        except Exception as exc:
            logger.warning("Failed to warm session: %s", exc)

        if self.session.cookies.get("csrf"):
            self.csrf_token = self.session.cookies.get("csrf")
            return self.csrf_token

        raise RuntimeError("Unable to obtain a valid Zomato CSRF token.")

    def get_location_suggestions(self, query: str) -> List[Dict[str, Any]]:
        """Calls Zomato Search API and falls back to preloaded city HTML if blocked/empty."""
        self.warm_session()
        resp = None
        try:
            resp = self.session.get(LOCATION_SEARCH_API_URL, params={"q": query}, timeout=self.config.request_timeout)
            if resp.status_code == 401:
                self.warm_session(force=True)
                resp = self.session.get(LOCATION_SEARCH_API_URL, params={"q": query}, timeout=self.config.request_timeout)
        except Exception as exc:
            logger.warning("Location API request error for '%s': %s", query, exc)

        valid_suggestions: List[Dict[str, Any]] = []
        if resp is not None and resp.status_code == 200:
            try:
                data = resp.json()
                raw_suggestions = data.get("locationSuggestions", []) if isinstance(data, dict) else (data if isinstance(data, list) else [])
                for s in raw_suggestions:
                    lat, lon = extract_latlums_from_suggestion(s)
                    if lat is not None and lon is not None:
                        title = str(s.get("entity_title") or s.get("display_title") or s.get("entity_name") or "Location").strip()
                        valid_suggestions.append({
                            "entity_id": s.get("entity_id"),
                            "entity_type": s.get("entity_type"),
                            "entity_title": title,
                            "entity_name": str(s.get("entity_name") or title).strip(),
                            "latitude": lat,
                            "longitude": lon,
                            "raw_suggestion": s,
                        })
            except Exception as exc:
                logger.warning("Failed to parse JSON from location search response: %s", exc)

        if not valid_suggestions:
            valid_suggestions.extend(fetch_city_html_fallback(self.session, query, timeout=self.config.request_timeout))

        return valid_suggestions

    def search_latlums_by_keyword(self, query: str) -> Tuple[float, float, Dict[str, Any]]:
        """Finds coordinates for the nearest location suggestion matching `query`."""
        self.warm_session()
        resp = None
        try:
            resp = self.session.get(LOCATION_SEARCH_API_URL, params={"q": query}, timeout=self.config.request_timeout)
            if resp.status_code == 401:
                self.warm_session(force=True)
                resp = self.session.get(LOCATION_SEARCH_API_URL, params={"q": query}, timeout=self.config.request_timeout)
        except Exception as exc:
            logger.warning("Keyword search request error for '%s': %s", query, exc)

        suggestions = []
        if resp is not None and resp.status_code == 200:
            try:
                data = resp.json()
                suggestions = data.get("locationSuggestions", []) if isinstance(data, dict) else (data if isinstance(data, list) else [])
            except Exception:
                suggestions = []

        if not suggestions:
            html_sugs = fetch_city_html_fallback(self.session, query, timeout=self.config.request_timeout)
            if html_sugs and html_sugs[0].get("latitude") is not None:
                first = html_sugs[0]
                return first["latitude"], first["longitude"], first
            raise ValueError(f"No location suggestions returned for search keyword: '{query}'")

        nearest = find_nearest_suggestion(query, suggestions)
        lat, lon = extract_latlums_from_suggestion(nearest)
        if lat is None or lon is None:
            html_sugs = fetch_city_html_fallback(self.session, query, timeout=self.config.request_timeout)
            if html_sugs and html_sugs[0].get("latitude") is not None:
                return html_sugs[0]["latitude"], html_sugs[0]["longitude"], html_sugs[0]
            raise ValueError(f"Unable to extract lat/lon coordinates from suggestion: {nearest}")

        return lat, lon, nearest

    def resolve_location(
        self,
        city: str,
        lat: Optional[float] = None,
        lon: Optional[float] = None,
        location: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Resolves coordinates and Zomato spatial IDs (`placeId`, `cellId`, `deliverySubzoneId`)."""
        matched_suggestion: Optional[Dict[str, Any]] = None
        search_query = location if location else city
        if lat is None or lon is None:
            lat, lon, matched_suggestion = self.search_latlums_by_keyword(search_query)

        loc_data: Dict[str, Any] = {}
        try:
            resp = self.session.get(LOCATION_GET_API_URL, params={"lat": lat, "lon": lon}, timeout=self.config.request_timeout)
            if resp.status_code == 401:
                self.warm_session(force=True)
                resp = self.session.get(LOCATION_GET_API_URL, params={"lat": lat, "lon": lon}, timeout=self.config.request_timeout)
            if resp.status_code == 200:
                loc_data = resp.json().get("locationDetails", {})
        except Exception as exc:
            logger.warning("Search API (location/get) request failed: %s", exc)

        clean_city_name = str(city or loc_data.get("cityName") or "").strip()
        if "," in clean_city_name:
            clean_city_name = clean_city_name.split(",")[-1].strip()
        city_slug = clean_city_name.lower().replace(" ", "-")
        exact_url = f"{BASE_URL}/{city_slug}/restaurants"

        raw_place = loc_data.get("placeName") or loc_data.get("entityName") or (matched_suggestion.get("entity_name") if matched_suggestion else "")
        sug_title = (matched_suggestion.get("entity_title") or matched_suggestion.get("display_title") if matched_suggestion else "") or ""
        loc_locality = str(raw_place).split(",")[0].strip() if raw_place else ""
        city_name = str(loc_data.get("cityName") or clean_city_name or city).strip()

        if location:
            primary_location = location
        elif sug_title and sug_title.lower() != city_name.lower():
            primary_location = sug_title
        elif loc_locality and loc_locality.lower() != city_name.lower():
            primary_location = loc_locality
        else:
            primary_location = sug_title or loc_locality or city_name

        return {
            "entity_id": str(loc_data.get("entityId") or (matched_suggestion.get("entity_id") if matched_suggestion else "0")),
            "entity_type": loc_data.get("entityType") or (matched_suggestion.get("entity_type") if matched_suggestion else "subzone"),
            "city_id": str(loc_data.get("cityId") or (matched_suggestion.get("entity_id") if matched_suggestion and matched_suggestion.get("entity_type") == "city" else "0")),
            "city_name": city_name,
            "location_name": primary_location,
            "folder_name": f"{slugify(primary_location) or 'location'}_{slugify(city_name) or 'city'}",
            "latitude": loc_data.get("latitude") or lat,
            "longitude": loc_data.get("longitude") or lon,
            "user_defined_latitude": loc_data.get("userDefinedLatitude") or lat,
            "user_defined_longitude": loc_data.get("userDefinedLongitude") or lon,
            "country_id": str(loc_data.get("countryId") or "1"),
            "country_name": loc_data.get("countryName") or "India",
            "place_id": str(loc_data.get("placeId") or "0"),
            "cell_id": str(loc_data.get("cellId") or "0"),
            "delivery_subzone_id": loc_data.get("deliverySubzoneId") or 0,
            "place_type": loc_data.get("placeType") or "DSZ",
            "place_name": raw_place or primary_location,
            "exact_location_url": exact_url,
        }

    def build_restaurants_payload(
        self,
        loc: Dict[str, Any],
        page: int,
        offset: int,
        search_metadata: Optional[Dict[str, Any]] = None,
        context: str = "delivery",
    ) -> Dict[str, Any]:
        """Builds the POST payload for Zomato Restaurants API supporting delivery and dineout contexts."""
        if context == "delivery":
            filters_obj: Dict[str, Any] = {
                "searchMetadata": search_metadata or {},
                "dineoutAdsMetaData": {},
                "appliedFilter": [
                    {
                        "filterType": "category_sheet",
                        "filterValue": "delivery_home",
                        "isHidden": True,
                        "isApplied": True,
                        "postKey": '{"category_context":"delivery_home"}',
                    }
                ],
                "urlParamsForAds": {},
            }
            return {
                "context": "delivery",
                "filters": json.dumps(filters_obj, separators=(",", ":")),
                "addressId": 0,
                "entityId": int(loc.get("entity_id", 0)) if str(loc.get("entity_id", "0")).isdigit() else 0,
                "entityType": str(loc.get("entity_type", "city")),
                "locationType": "",
                "isOrderLocation": 1,
                "cityId": int(loc.get("city_id", 0)) if str(loc.get("city_id", "0")).isdigit() else 0,
                "latitude": str(float(loc.get("latitude") or 17.3850)),
                "longitude": str(float(loc.get("longitude") or 78.4867)),
                "userDefinedLatitude": float(loc.get("user_defined_latitude") or loc.get("latitude") or 17.3850),
                "userDefinedLongitude": float(loc.get("user_defined_longitude") or loc.get("longitude") or 78.4867),
                "entityName": str(loc.get("place_name") or loc.get("location_name") or loc.get("city_name", "City")),
                "orderLocationName": str(loc.get("place_name") or loc.get("location_name") or loc.get("city_name", "City")),
                "cityName": str(loc.get("city_name", "City")),
                "countryId": int(loc.get("country_id", 1)) if str(loc.get("country_id", "1")).isdigit() else 1,
                "countryName": str(loc.get("country_name", "India")),
                "displayTitle": str(loc.get("location_name") or loc.get("city_name", "City")),
                "o2Serviceable": True,
                "placeId": str(loc.get("place_id", "0")),
                "cellId": str(loc.get("cell_id", "0")),
                "deliverySubzoneId": int(loc.get("delivery_subzone_id", 0)) if str(loc.get("delivery_subzone_id", "0")).isdigit() else 0,
                "placeType": str(loc.get("place_type", "DSZ")),
                "placeName": str(loc.get("place_name") or loc.get("location_name") or loc.get("city_name", "City")),
                "isO2City": True,
                "fetchFromGoogle": False,
                "fetchedFromCookie": False,
                "isO2OnlyCity": True,
                "address_template": [],
                "otherRestaurantsUrl": "",
                "solr_offset": offset,
                "page": page,
                "total_restaurants_shown": offset,
            }

        return {
            "context": "dineout",
            "entityId": str(loc.get("entity_id", "0")),
            "entityType": str(loc.get("entity_type", "subzone")),
            "cityId": str(loc.get("city_id", "6")),
            "latitude": float(loc.get("latitude") or 17.3850),
            "longitude": float(loc.get("longitude") or 78.4867),
            "userDefinedLatitude": float(loc.get("user_defined_latitude") or loc.get("latitude") or 17.3850),
            "userDefinedLongitude": float(loc.get("user_defined_longitude") or loc.get("longitude") or 78.4867),
            "cityName": str(loc.get("city_name", "City")),
            "countryId": str(loc.get("country_id", "1")),
            "countryName": str(loc.get("country_name", "India")),
            "placeId": str(loc.get("place_id", "0")),
            "deliverySubzoneId": loc.get("delivery_subzone_id", 0),
            "placeType": str(loc.get("place_type", "DSZ")),
            "cellId": str(loc.get("cell_id", "0")),
            "filters": json.dumps({"searchMetadata": search_metadata}) if search_metadata else "{}",
            "solr_offset": offset,
            "page": page,
            "total_restaurants_shown": offset,
            "total_results_shown": offset,
            "vg_set": True,
        }
