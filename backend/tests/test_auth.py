"""
test_auth.py
Unit tests for Google OAuth 2.0 authentication endpoints.
"""

from unittest.mock import patch
from django.contrib.auth.models import User
from django.test import TestCase, Client
from scraper_app.models import LatLongData, UserProfile


class GoogleAuthTestCase(TestCase):
    def setUp(self):
        self.client = Client()

    def test_google_auth_config_api(self):
        """Tests that /api/auth/google/config/ returns client_id."""
        response = self.client.get("/api/auth/google/config/")
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data.get("status"), "success")
        self.assertTrue("client_id" in data)

    def test_get_current_user_unauthenticated(self):
        """Tests that /api/auth/me/ returns authenticated: False when not logged in."""
        response = self.client.get("/api/auth/me/")
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertFalse(data.get("authenticated"))
        self.assertIsNone(data.get("user"))

    def test_google_auth_callback_missing_credential(self):
        """Tests that /api/auth/google/ returns 400 when credential is missing."""
        response = self.client.post("/api/auth/google/", data="{}", content_type="application/json")
        self.assertEqual(response.status_code, 400)
        data = response.json()
        self.assertEqual(data.get("status"), "error")

    @patch("scraper_app.views.auth_views.id_token.verify_oauth2_token")
    def test_google_auth_callback_success(self, mock_verify):
        """Tests successful Google authentication, user creation, and session login."""
        mock_verify.return_value = {
            "sub": "google-test-sub-12345",
            "email": "testuser@example.com",
            "name": "Test Scraper User",
            "picture": "https://lh3.googleusercontent.com/test-pic.jpg",
            "email_verified": True,
        }

        response = self.client.post(
            "/api/auth/google/",
            data='{"credential": "mocked-valid-jwt-token"}',
            content_type="application/json",
        )
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data.get("status"), "success")
        user_info = data.get("user", {})
        self.assertEqual(user_info.get("email"), "testuser@example.com")
        self.assertEqual(user_info.get("google_id"), "google-test-sub-12345")
        self.assertEqual(user_info.get("name"), "Test Scraper User")
        self.assertEqual(user_info.get("avatar"), "https://lh3.googleusercontent.com/test-pic.jpg")

        # Verify PostgreSQL database entries
        user = User.objects.get(email="testuser@example.com")
        self.assertEqual(user.first_name, "Test")
        self.assertEqual(user.last_name, "Scraper User")
        self.assertTrue(hasattr(user, "profile"))
        self.assertEqual(user.profile.google_id, "google-test-sub-12345")
        self.assertEqual(user.profile.avatar_url, "https://lh3.googleusercontent.com/test-pic.jpg")

        # Verify /api/auth/me/ now returns authenticated: True
        me_resp = self.client.get("/api/auth/me/")
        self.assertEqual(me_resp.status_code, 200)
        me_data = me_resp.json()
        self.assertTrue(me_data.get("authenticated"))
        self.assertEqual(me_data["user"]["email"], "testuser@example.com")
        self.assertEqual(me_data["user"]["google_id"], "google-test-sub-12345")

        # Verify logout
        logout_resp = self.client.post("/api/auth/logout/")
        self.assertEqual(logout_resp.status_code, 200)
        self.assertEqual(logout_resp.json().get("status"), "success")

        # Verify /api/auth/me/ is now unauthenticated
        me_after_logout = self.client.get("/api/auth/me/")
        self.assertFalse(me_after_logout.json().get("authenticated"))

    @patch("scraper_app.views.search_locations_views.ZomatoScraper")
    def test_authenticated_search_locations_binds_user(self, mock_scraper_cls):
        """Tests that location searches performed by an authenticated user attach user to LatLongData."""
        mock_scraper = mock_scraper_cls.return_value
        mock_scraper.get_location_suggestions.return_value = [
            {
                "entity_id": "111",
                "entity_type": "subzone",
                "entity_title": "Indiranagar",
                "entity_name": "Indiranagar, Bengaluru",
                "latitude": 12.9716,
                "longitude": 77.5946,
            }
        ]

        # Create and log in a user
        user = User.objects.create(username="geo_user", email="geo_user@example.com")
        self.client.force_login(user)

        resp = self.client.get("/api/search-locations/?query=Indiranagar")
        self.assertEqual(resp.status_code, 200)

        # Verify latlong_data records have user assigned
        stored_records = LatLongData.objects.filter(search_query="Indiranagar")
        self.assertTrue(stored_records.exists())
        for rec in stored_records:
            self.assertEqual(rec.user, user)

    def test_unauthenticated_api_endpoints_return_401(self):
        """Verifies that protected API endpoints reject unauthenticated requests with HTTP 401."""
        endpoints = [
            "/api/collection-stats/",
            "/api/completed-batches/",
            "/api/get-schema-fields/",
            "/api/search-locations/?query=Hyderabad",
        ]
        for url in endpoints:
            resp = self.client.get(url)
            self.assertEqual(resp.status_code, 401, f"Expected 401 for {url}, got {resp.status_code}")
            data = resp.json()
            self.assertEqual(data.get("code"), "unauthenticated")
            self.assertEqual(data.get("status"), "error")

    def test_authenticated_api_endpoints_return_200(self):
        """Verifies that authenticated users can access protected API endpoints."""
        user = User.objects.create(username="auth_tester", email="auth_tester@example.com")
        self.client.force_login(user)

        endpoints = [
            "/api/collection-stats/",
            "/api/completed-batches/",
            "/api/get-schema-fields/",
        ]
        for url in endpoints:
            resp = self.client.get(url)
            self.assertEqual(resp.status_code, 200, f"Expected 200 for {url}, got {resp.status_code}")
            data = resp.json()
            self.assertEqual(data.get("status"), "success")

    @patch("scraper_app.views.auth_views.id_token.verify_oauth2_token")
    def test_relogin_with_same_google_id_reuses_same_user_id(self, mock_verify):
        """Verifies that subsequent logins with the exact same google_id reuse the existing User record and user.id."""
        mock_verify.return_value = {
            "sub": "105697140295126583646",
            "email": "somasekhar.chinta@gamyam.co",
            "name": "Somasekhar Chinta",
            "picture": "https://lh3.googleusercontent.com/pic.jpg",
            "email_verified": True,
        }

        # First login (registration / initial creation)
        resp1 = self.client.post(
            "/api/auth/google/",
            data='{"credential": "mocked-token-1"}',
            content_type="application/json",
        )
        self.assertEqual(resp1.status_code, 200)
        user_1 = resp1.json()["user"]
        self.assertEqual(user_1["google_id"], "105697140295126583646")
        user_id_1 = user_1["id"]

        # Logout
        self.client.post("/api/auth/logout/")

        # Second login (re-login with same google_id)
        resp2 = self.client.post(
            "/api/auth/google/",
            data='{"credential": "mocked-token-2"}',
            content_type="application/json",
        )
        self.assertEqual(resp2.status_code, 200)
        user_2 = resp2.json()["user"]
        self.assertEqual(user_2["google_id"], "105697140295126583646")
        user_id_2 = user_2["id"]

        # Assert User ID is 100% identical and no duplicate records were created
        self.assertEqual(user_id_1, user_id_2)
        self.assertEqual(User.objects.filter(email="somasekhar.chinta@gamyam.co").count(), 1)
        self.assertEqual(UserProfile.objects.filter(google_id="105697140295126583646").count(), 1)
        # Verify google_id is the primary key of UserProfile
        profile = UserProfile.objects.get(google_id="105697140295126583646")
        self.assertEqual(profile.pk, "105697140295126583646")
        self.assertEqual(profile.google_id, profile.pk)

    def test_user_based_downloads_isolation_and_export_csv(self):
        """Verifies that users only see their own completed batches and cannot export other users' batches."""
        from scraper_app.models import ScrapeBatch

        user_a = User.objects.create(username="user_a", email="user_a@example.com")
        user_b = User.objects.create(username="user_b", email="user_b@example.com")

        batch_a = ScrapeBatch.objects.create(
            user=user_a,
            city="Hyderabad",
            location="Gachibowli",
            status="completed",
            progress=100,
            total_restaurants=10,
            completed_jobs=10,
        )
        batch_b = ScrapeBatch.objects.create(
            user=user_b,
            city="Bengaluru",
            location="Koramangala",
            status="completed",
            progress=100,
            total_restaurants=15,
            completed_jobs=15,
        )

        # 1. Log in as user_a
        self.client.force_login(user_a)
        resp_a = self.client.get("/api/completed-batches/")
        self.assertEqual(resp_a.status_code, 200)
        batch_ids_a = [b["batch_id"] for b in resp_a.json()["batches"]]
        self.assertIn(str(batch_a.batch_id), batch_ids_a)
        self.assertNotIn(str(batch_b.batch_id), batch_ids_a)

        # User A can export Batch A
        export_a = self.client.get(f"/api/export-csv/{batch_a.batch_id}/")
        self.assertEqual(export_a.status_code, 200)

        # User A is denied downloading Batch B (403 Forbidden)
        export_b_denied = self.client.get(f"/api/export-csv/{batch_b.batch_id}/")
        self.assertEqual(export_b_denied.status_code, 403)
        self.assertEqual(export_b_denied.json().get("code"), "permission_denied")

        # 2. Log in as user_b
        self.client.force_login(user_b)
        resp_b = self.client.get("/api/completed-batches/")
        self.assertEqual(resp_b.status_code, 200)
        batch_ids_b = [b["batch_id"] for b in resp_b.json()["batches"]]
        self.assertIn(str(batch_b.batch_id), batch_ids_b)
        self.assertNotIn(str(batch_a.batch_id), batch_ids_b)

    def test_simultaneous_multiuser_scrape_requests_isolation(self):
        """Verifies that multiple users submitting scrape requests create isolated batches without collision."""
        from scraper_app.models import ScrapeBatch

        user_1 = User.objects.create(username="concur_1", email="concur_1@example.com")
        user_2 = User.objects.create(username="concur_2", email="concur_2@example.com")

        client_1 = Client()
        client_1.force_login(user_1)
        client_2 = Client()
        client_2.force_login(user_2)

        # User 1 submits a scrape
        resp_1 = client_1.post(
            "/api/start-scrape/",
            data={"city": "Hyderabad", "location": "Banjara Hills"},
            content_type="application/json",
        )
        self.assertEqual(resp_1.status_code, 200)
        data_1 = resp_1.json()
        batch_id_1 = data_1.get("batch_id")

        # User 2 submits a scrape
        resp_2 = client_2.post(
            "/api/start-scrape/",
            data={"city": "Bengaluru", "location": "Koramangala"},
            content_type="application/json",
        )
        self.assertEqual(resp_2.status_code, 200)
        data_2 = resp_2.json()
        batch_id_2 = data_2.get("batch_id")

        # Verify distinct batches created and assigned to proper users
        self.assertNotEqual(batch_id_1, batch_id_2)
        b1 = ScrapeBatch.objects.get(batch_id=batch_id_1)
        b2 = ScrapeBatch.objects.get(batch_id=batch_id_2)

        self.assertEqual(b1.user, user_1)
        self.assertEqual(b2.user, user_2)
        self.assertEqual(b1.city, "Hyderabad")
        self.assertEqual(b2.city, "Bengaluru")

    def test_multiuser_dashboard_apis_strict_isolation(self):
        """
        Verifies that all dashboard endpoints strictly enforce multi-tenant isolation:
        User A cannot view status, data, terminate, or delete User B's batch (HTTP 403).
        """
        from scraper_app.models import ScrapeBatch

        user_a = User.objects.create(username="iso_a", email="iso_a@example.com")
        user_b = User.objects.create(username="iso_b", email="iso_b@example.com")

        batch_a = ScrapeBatch.objects.create(
            user=user_a,
            city="Hyderabad",
            location="Banjara Hills",
            status="processing_restaurants",
            progress=50,
        )
        batch_b = ScrapeBatch.objects.create(
            user=user_b,
            city="Bengaluru",
            location="Indiranagar",
            status="processing_restaurants",
            progress=40,
        )

        client_a = Client()
        client_a.force_login(user_a)
        client_b = Client()
        client_b.force_login(user_b)

        # 1. Scrape Status Isolation
        # User A accessing Batch B's status -> 403 Forbidden
        status_denied = client_a.get(f"/api/scrape-status/{batch_b.batch_id}/")
        self.assertEqual(status_denied.status_code, 403)
        self.assertEqual(status_denied.json().get("code"), "permission_denied")

        # User A accessing own Batch A's status -> 200 OK
        status_ok = client_a.get(f"/api/scrape-status/{batch_a.batch_id}/")
        self.assertEqual(status_ok.status_code, 200)
        self.assertEqual(status_ok.json().get("request_id"), str(batch_a.batch_id))

        # 2. Active Status Isolation
        # User A requesting "active" batch only receives Batch A
        active_a = client_a.get("/api/scrape-status/active/")
        self.assertEqual(active_a.status_code, 200)
        self.assertEqual(active_a.json().get("request_id"), str(batch_a.batch_id))

        # User B requesting "active" batch only receives Batch B
        active_b = client_b.get("/api/scrape-status/active/")
        self.assertEqual(active_b.status_code, 200)
        self.assertEqual(active_b.json().get("request_id"), str(batch_b.batch_id))

        # 3. Scrape Data Isolation
        # User A accessing Batch B's data -> 403 Forbidden
        data_denied = client_a.get(f"/api/scrape-data/{batch_b.batch_id}/")
        self.assertEqual(data_denied.status_code, 403)
        self.assertEqual(data_denied.json().get("code"), "permission_denied")

        # User B accessing own Batch B's data -> 200 OK
        data_ok = client_b.get(f"/api/scrape-data/{batch_b.batch_id}/")
        self.assertEqual(data_ok.status_code, 200)

        # 4. Terminate Batch Isolation
        # User A attempting to terminate Batch B -> 403 Forbidden
        term_denied = client_a.post(f"/api/terminate-batch/{batch_b.batch_id}/")
        self.assertEqual(term_denied.status_code, 403)
        self.assertEqual(term_denied.json().get("code"), "permission_denied")

        # 5. Delete Batch Isolation
        # User A attempting to delete Batch B -> 403 Forbidden
        del_denied = client_a.delete(f"/api/delete-batch/{batch_b.batch_id}/")
        self.assertEqual(del_denied.status_code, 403)
        self.assertEqual(del_denied.json().get("code"), "permission_denied")

        # Verify Batch B was NOT modified or deleted by User A's attempts
        batch_b.refresh_from_db()
        self.assertEqual(batch_b.status, "processing_restaurants")






