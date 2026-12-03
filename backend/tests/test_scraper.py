"""
tests/test_scraper.py
Focused unit tests for config.py, scraper.py, and build_delivery_document without
legacy MongoDB or disk output folder dependencies.
"""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import django
from django.apps import apps

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "zomato_scraper.settings")
if not apps.ready:
    django.setup()

import config
from config import Config
from scraper import (
    ZomatoScraper,
    build_locus_cookie,
    extract_latlums_from_suggestion,
    extract_restaurant_page_url,
    extract_zomato_preloaded_state,
    fetch_city_html_fallback,
    find_nearest_suggestion,
    slugify,
)
from scraper_app.views.parser_views import (
    build_delivery_document,
    extract_total_reviews_from_restaurant_data,
    parse_numeric_metric,
)


class ConfigTests(unittest.TestCase):
    def test_no_output_dirs_or_mongo_config_left(self):
        for removed_attr in (
            "OUTPUT_DIR",
            "DETAILS_DIR",
            "REVIEWS_DIR",
            "DELIVERY_DIR",
            "DEFAULT_MONGO_URI",
            "DEFAULT_MONGO_DB",
        ):
            self.assertFalse(hasattr(config, removed_attr), f"{removed_attr} should be removed")

    def test_config_from_custom_env(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            env_path = Path(tmpdir) / ".env"
            env_path.write_text(
                "CITY=Visakhapatnam\n"
                "LATITUDE=17.6868\n"
                "LONGITUDE=83.2185\n"
                "MAX_PAGES=4\n"
                "MAX_REVIEW_PAGES=2\n"
                "SINGLE_QUEUE_NAME=zomato\n",
                encoding="utf-8",
            )
            cfg = Config(env_path=env_path)
            self.assertEqual(cfg.city, "Visakhapatnam")
            self.assertAlmostEqual(cfg.latitude, 17.6868)
            self.assertAlmostEqual(cfg.longitude, 83.2185)
            self.assertEqual(cfg.max_pages, 4)
            self.assertEqual(cfg.max_review_pages, 2)
            self.assertEqual(cfg.single_queue_name, "zomato")


class HelperFunctionTests(unittest.TestCase):
    def test_slugify(self):
        self.assertEqual(slugify("Banjara Hills, Hyderabad!"), "banjara_hills_hyderabad")
        self.assertEqual(slugify("   "), "")

    def test_extract_zomato_preloaded_state_json_parse_and_direct_dict(self):
        payload = {"pages": {"restaurant": {"123": {"sections": {"SECTION_BASIC_INFO": {"name": "Spice"}}}}}}
        html_str = (
            '<html><script>window.__PRELOADED_STATE__ = JSON.parse("'
            + json.dumps(payload).replace('"', '\\"')
            + '");</script></html>'
        )
        self.assertEqual(extract_zomato_preloaded_state(html_str), payload)

        html_direct = f"<html><script>window.__PRELOADED_STATE__ = {json.dumps(payload)};</script></html>"
        self.assertEqual(extract_zomato_preloaded_state(html_direct), payload)

    def test_extract_latlums_and_find_nearest_suggestion(self):
        s1 = {
            "entity_title": "Madhapur",
            "entity_name": "Madhapur, Hyderabad",
            "entity_type": "subzone",
            "entity_id": 10,
            "entity_latitude": 17.448,
            "entity_longitude": 78.391,
        }
        s2 = {
            "entity_title": "Hyderabad Airport",
            "entity_name": "Shamshabad, Hyderabad",
            "entity_type": "locality",
            "entity_id": 20,
            "place": {"latitude": "17.2403", "longitude": "78.4294"},
        }
        self.assertEqual(extract_latlums_from_suggestion(s1), (17.448, 78.391))
        self.assertEqual(extract_latlums_from_suggestion(s2), (17.2403, 78.4294))

        best = find_nearest_suggestion("Madhapur", [s2, s1])
        self.assertEqual(best["entity_id"], 10)

    def test_extract_restaurant_page_url(self):
        self.assertEqual(
            extract_restaurant_page_url({"info": {"clickUrl": "/hyderabad/biryani-house/order"}}),
            "/hyderabad/biryani-house/order",
        )
        self.assertEqual(
            extract_restaurant_page_url({"cardAction": {"text": "Go", "clickUrl": "https://www.zomato.com/x"}}),
            "/x",
        )
        self.assertIsNone(extract_restaurant_page_url({"info": {}}))

    def test_build_locus_cookie_format(self):
        cookie = build_locus_cookie(city_id=6, lat=17.385, lon=78.4867, dsz_id=1234, city_name="Hyderabad")
        decoded = json.loads(cookie) if cookie.startswith("{") else None
        self.assertIn("cityId", cookie)
        self.assertIn("Hyderabad", cookie)
        if decoded:
            self.assertEqual(decoded["cityId"], 6)


class ZomatoScraperUnitTests(unittest.TestCase):
    def test_get_location_suggestions(self):
        scraper = ZomatoScraper(Config())
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "locationSuggestions": [
                {
                    "entity_title": "Beach Road",
                    "entity_name": "Beach Road, Visakhapatnam",
                    "entity_type": "subzone",
                    "entity_id": 55,
                    "entity_latitude": 17.71,
                    "entity_longitude": 83.32,
                }
            ]
        }
        with patch.object(scraper, "warm_session", return_value=None), patch.object(
            scraper.session, "get", return_value=mock_resp
        ):
            results = scraper.get_location_suggestions("Beach Road")
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["entity_id"], 55)
        self.assertAlmostEqual(results[0]["latitude"], 17.71)

    def test_search_latlums_and_resolve_location(self):
        scraper = ZomatoScraper(Config())
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "locationSuggestions": [
                {
                    "entity_title": "Gachibowli",
                    "entity_name": "Gachibowli, Hyderabad",
                    "entity_type": "subzone",
                    "entity_id": 88,
                    "city_id": 6,
                    "entity_latitude": 17.4401,
                    "entity_longitude": 78.3489,
                }
            ]
        }
        with patch.object(scraper, "warm_session", return_value=None), patch.object(
            scraper.session, "get", return_value=mock_resp
        ):
            lat, lon, meta = scraper.search_latlums_by_keyword("Gachibowli")
            self.assertAlmostEqual(lat, 17.4401)
            self.assertAlmostEqual(lon, 78.3489)
            self.assertEqual(meta["entity_id"], 88)

            resolved = scraper.resolve_location(city="Hyderabad", location="Gachibowli")
            self.assertAlmostEqual(resolved["latitude"], 17.4401)
            self.assertEqual(str(resolved["entity_id"]), "88")

    def test_build_restaurants_payload_increments_and_delivery_context(self):
        scraper = ZomatoScraper(Config())
        loc = {
            "city_name": "Hyderabad",
            "city_id": 6,
            "latitude": 17.44,
            "longitude": 78.35,
            "entity_type": "subzone",
            "entity_id": 88,
            "delivery_subzone_id": 88,
        }
        p1 = scraper.build_restaurants_payload(loc, page=1, offset=0, context="delivery")
        p2 = scraper.build_restaurants_payload(loc, page=2, offset=12, context="delivery")
        self.assertEqual(p1["context"], "delivery")
        self.assertIsInstance(p1["filters"], str)
        self.assertEqual(p2["page"], 2)
        self.assertEqual(p2["solr_offset"], 12)

    def test_fetch_city_html_fallback(self):
        mock_session = MagicMock()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = (
            "<html><script>window.__PRELOADED_STATE__ = "
            + json.dumps(
                {
                    "location": {
                        "currentLocation": {
                            "cityId": 42,
                            "cityName": "Palakollu",
                            "entityType": "city",
                            "entityId": 42,
                            "latitude": 16.5167,
                            "longitude": 81.7333,
                        }
                    }
                }
            )
            + ";</script></html>"
        )
        mock_session.get.return_value = mock_resp
        suggestions = fetch_city_html_fallback(mock_session, "Palakollu")
        self.assertTrue(len(suggestions) >= 1)
        self.assertEqual(suggestions[0]["entity_id"], 42)
        self.assertAlmostEqual(suggestions[0]["latitude"], 16.5167)


class DeliveryParserTests(unittest.TestCase):
    def test_parse_numeric_metric_and_total_reviews(self):
        self.assertEqual(parse_numeric_metric("1,240"), 1240)
        self.assertEqual(parse_numeric_metric(None), 0)

        detail_data = {
            "sections": {
                "SECTION_BASIC_INFO": {
                    "rating": {"votes": "450", "aggregate_rating": "4.3"},
                    "rating_new": {
                        "ratings": {
                            "DINING": {"reviewCount": "120", "rating": "4.1"},
                            "DELIVERY": {"reviewCount": "330", "rating": "4.4"},
                        }
                    },
                }
            }
        }
        self.assertEqual(extract_total_reviews_from_restaurant_data(detail_data), 450)

    def test_build_delivery_document_full_and_selected_fields(self):
        detail_data = {
            "resId": 999111,
            "sections": {
                "SECTION_BASIC_INFO": {
                    "name": "Coastal Spice",
                    "res_id": 999111,
                    "cuisine_string": "Andhra, Seafood",
                    "timing": {"timing_desc": "11am - 11pm"},
                    "rating": {"aggregate_rating": "4.4", "votes": "500"},
                    "rating_new": {
                        "ratings": {
                            "DINING": {"rating": "4.2", "reviewCount": "150"},
                            "DELIVERY": {"rating": "4.5", "reviewCount": "350"},
                        }
                    },
                },
                "SECTION_RES_CONTACT": {
                    "address": "12 Beach Road, Vizag",
                    "phoneDetails": {"phoneStr": "+91 9876543210"},
                    "latitude": "17.71",
                    "longitude": "83.32",
                },
            },
            "pageUrl": "/visakhapatnam/coastal-spice/order",
        }
        reviews_data = {
            "reviews": [
                {
                    "entities": {
                        "REVIEWS": {
                            "r1": {
                                "id": "r1",
                                "userName": "Asha",
                                "rating": "5",
                                "reviewText": "Great prawns!",
                                "timestamp": "Yesterday",
                            }
                        }
                    }
                }
            ]
        }

        doc = build_delivery_document(
            detail_data=detail_data,
            reviews_data=reviews_data,
            restaurant_id=999111,
            request_id="req-123",
            city="Visakhapatnam",
            location="Beach Road",
        )
        self.assertIsNotNone(doc)
        self.assertEqual(doc["name"], "Coastal Spice")
        self.assertEqual(doc["city"], "Visakhapatnam")
        self.assertEqual(doc["total_reviews"], 1)
        self.assertEqual(len(doc["reviews"]), 1)

        filtered = build_delivery_document(
            detail_data=detail_data,
            reviews_data=reviews_data,
            restaurant_id=999111,
            request_id="req-123",
            city="Visakhapatnam",
            location="Beach Road",
            selected_fields=["name", "cuisines"],
        )
        self.assertIn("name", filtered)
        self.assertIn("cuisines", filtered)
        self.assertNotIn("reviews", filtered)


if __name__ == "__main__":
    unittest.main()
