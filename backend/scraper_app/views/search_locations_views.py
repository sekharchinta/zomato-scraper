"""
views/search_locations_views.py
Step 1 of Pipeline: Gathers live Zomato location suggestions & coordinates,
persists them into PostgreSQL 'latlong_data' (LatLongData), and exposes the
SearchLocationsAPIView DRF endpoint (GET & POST /api/search-locations/).
"""

import logging
import uuid
from typing import Any, Dict, List, Optional
from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from config import Config
from scraper import ZomatoScraper
from scraper_app.models import LatLongData
from scraper_app.serializers.location_serializers import SearchLocationInputSerializer

logger = logging.getLogger("location_extractor")


def extract_locations_and_store(
    query: str,
    request_id: Optional[Any] = None,
    user: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """
    Extracts all location suggestions and coordinates for a user-entered location query.
    Generates ONE unified requestid (UUID) for the entire batch of locations entered by the user.
    All extracted locations in the batch are saved in 'latlong_data' with that exact requestid.
    """
    clean_query = str(query or "").strip()
    if not clean_query:
        return []

    req_uuid: uuid.UUID
    if isinstance(request_id, uuid.UUID):
        req_uuid = request_id
    elif isinstance(request_id, str) and request_id.strip():
        try:
            req_uuid = uuid.UUID(request_id.strip())
        except ValueError:
            req_uuid = uuid.uuid4()
    else:
        req_uuid = uuid.uuid4()
    req_id_str = str(req_uuid)

    logger.info("[LOCATION_EXTRACTOR] Extracting locations for query: '%s' (batch request_id=%s)", clean_query, req_id_str)
    scraper = ZomatoScraper(config=Config(enable_mongo=False))
    raw_suggestions = []
    try:
        raw_suggestions = scraper.get_location_suggestions(clean_query)
    except Exception as exc:
        logger.warning("[LOCATION_EXTRACTOR] Error fetching suggestions for '%s': %s", clean_query, exc)
    finally:
        scraper.close()

    formatted_locations: List[Dict[str, Any]] = []
    stored_records: List[LatLongData] = []

    clean_q_lower = clean_query.lower()
    for s in (raw_suggestions or []):
        entity_id = str(s.get("entity_id") or "0")
        entity_type = str(s.get("entity_type") or "subzone")
        entity_title = str(s.get("entity_title") or s.get("entity_name") or clean_query.title()).strip()
        entity_name = str(s.get("entity_name") or entity_title).strip()
        raw_sug = s.get("raw_suggestion") if isinstance(s.get("raw_suggestion"), dict) else {}
        city_name_from_sug = str(raw_sug.get("cityName") or "").strip()

        if len(clean_q_lower) >= 3:
            sug_text = f"{entity_name} {city_name_from_sug}".lower()
            if clean_q_lower not in sug_text:
                continue

        parent_city = city_name_from_sug or clean_query.title()

        lat_val = s.get("latitude")
        lon_val = s.get("longitude")
        if lat_val is None and raw_sug:
            lat_val = raw_sug.get("latitude") or raw_sug.get("userDefinedLatitude")
        if lon_val is None and raw_sug:
            lon_val = raw_sug.get("longitude") or raw_sug.get("userDefinedLongitude")

        lat = None
        lon = None
        try:
            if lat_val is not None:
                lat = float(lat_val)
        except (ValueError, TypeError):
            lat = None

        try:
            if lon_val is not None:
                lon = float(lon_val)
        except (ValueError, TypeError):
            lon = None

        place_id = str(raw_sug.get("placeId") or s.get("place_id") or "")
        cell_id = str(raw_sug.get("cellId") or s.get("cell_id") or "")
        subzone_id_val = raw_sug.get("deliverySubzoneId") or s.get("delivery_subzone_id") or 0
        try:
            subzone_id = int(subzone_id_val)
        except (ValueError, TypeError):
            subzone_id = 0

        record = LatLongData(
            requestid=req_uuid,
            user=user,
            search_query=clean_query,
            city=parent_city,
            entity_id=entity_id,
            entity_type=entity_type,
            entity_title=entity_title,
            entity_name=entity_name,
            latitude=lat,
            longitude=lon,
            place_id=place_id,
            cell_id=cell_id,
            delivery_subzone_id=subzone_id,
            raw_data=raw_sug,
        )
        stored_records.append(record)

        formatted_locations.append(
            {
                "request_id": req_id_str,
                "entity_id": entity_id,
                "entity_type": entity_type,
                "entity_title": entity_title,
                "entity_name": entity_name,
                "latitude": lat,
                "longitude": lon,
                "place_id": place_id,
                "cell_id": cell_id,
                "delivery_subzone_id": subzone_id,
            }
        )

    if stored_records:
        try:
            LatLongData.objects.bulk_create(stored_records, ignore_conflicts=True)
            logger.info(
                "[LOCATION_EXTRACTOR] Successfully stored %d location suggestions with unified request_id '%s' in 'latlong_data' for query '%s'",
                len(stored_records),
                req_id_str,
                clean_query,
            )
        except Exception as db_err:
            logger.warning("[LOCATION_EXTRACTOR] Failed to bulk save latlong_data: %s", db_err)

    return formatted_locations


class SearchLocationsAPIView(APIView):
    """
    DRF APIView for live location discovery & DB persistence in LatLongData.
    Chosen APIView because it orchestrates external Zomato scraping, persists
    multiple subzone rows + a synthetic 'all' row, and supports both GET & POST.
    """

    permission_classes = [permissions.IsAuthenticated]

    def _gather_and_store(self, request, raw_input: dict, response_status: int) -> Response:
        serializer = SearchLocationInputSerializer(data=raw_input)
        if not serializer.is_valid():
            return Response(
                {"status": "error", "message": "Query parameter is required"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        query = serializer.validated_data["query"]
        req_uuid = serializer.validated_data.get("request_id") or uuid.uuid4()
        req_id = str(req_uuid)
        user = request.user if request.user and request.user.is_authenticated else None

        formatted_suggestions = extract_locations_and_store(query, request_id=req_id, user=user)

        first_lat = formatted_suggestions[0].get("latitude") if formatted_suggestions else None
        first_lon = formatted_suggestions[0].get("longitude") if formatted_suggestions else None

        if not formatted_suggestions:
            formatted_suggestions.append(
                {
                    "request_id": req_id,
                    "entity_id": 0,
                    "entity_type": "city",
                    "entity_title": query.title(),
                    "entity_name": f"{query.title()}, India",
                    "latitude": None,
                    "longitude": None,
                }
            )

        all_option_item = {
            "request_id": req_id,
            "entity_id": "0",
            "entity_type": "all",
            "entity_title": f"All Locations in {query.title()}",
            "entity_name": f"All Locations in {query.title()}",
            "latitude": first_lat,
            "longitude": first_lon,
        }

        try:
            LatLongData.objects.create(
                requestid=uuid.UUID(req_id),
                user=user,
                search_query=query,
                city=query.title(),
                entity_id="0",
                entity_type="all",
                entity_title=f"All Locations in {query.title()}",
                entity_name=f"All Locations in {query.title()}",
                latitude=first_lat,
                longitude=first_lon,
                raw_data={"all_locations": True, "total_subzones": len(formatted_suggestions)},
            )
        except Exception as all_err:
            logger.warning("[SEARCH_LOCATIONS] Error saving all_locations row: %s", all_err)

        return Response(
            {
                "status": "success",
                "request_id": req_id,
                "city": query,
                "total": len(formatted_suggestions),
                "suggestions": formatted_suggestions,
                "all_option": all_option_item,
            },
            status=response_status,
        )

    def get(self, request) -> Response:
        raw_input = {
            "query": request.query_params.get("query", ""),
            "request_id": request.query_params.get("request_id") or None,
        }
        return self._gather_and_store(request, raw_input, status.HTTP_200_OK)

    def post(self, request) -> Response:
        return self._gather_and_store(request, request.data, status.HTTP_201_CREATED)


_search_locations_view = SearchLocationsAPIView.as_view()


def search_locations_api(request):
    """Callable wrapper ensuring RequestFactory direct invocations also render DRF responses."""
    response = _search_locations_view(request)
    if hasattr(response, "render") and callable(response.render):
        response.render()
    return response
