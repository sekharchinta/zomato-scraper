"""
views/alerts_views.py
Operational Slack alert health check APIView.
"""

from rest_framework import permissions, status
from rest_framework.response import Response
from rest_framework.views import APIView

from scraper_app.alerts import is_slack_alert_enabled, send_slack_message


class TestSlackAlertAPIView(APIView):
    """Dispatches a live test notification to the configured Slack webhook."""

    permission_classes = [permissions.IsAuthenticated]

    def post(self, request) -> Response:
        if not is_slack_alert_enabled():
            return Response(
                {"status": "error", "message": "Slack alerts are disabled in configuration (SLACK_ALERT_ENABLED=false)"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        text = "⚡ *Zomato Scraper Test Alert*\nSlack webhook integration is operational and ready to receive extraction alerts."
        sent, info = send_slack_message(text=text, color="#2563eb")
        if sent:
            return Response({"status": "success", "message": "Slack alert sent successfully!"})
        return Response({"status": "error", "message": info}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


test_slack_alert_api = TestSlackAlertAPIView.as_view()
