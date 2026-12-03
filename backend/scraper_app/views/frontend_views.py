"""
views/frontend_views.py
Serves the compiled React SPA entry point unchanged.
"""

from django.conf import settings
from django.http import HttpRequest, HttpResponse
from django.shortcuts import render


def react_app_view(request: HttpRequest) -> HttpResponse:
    """Renders the compiled React SPA entry point."""
    frontend_dist = getattr(
        settings,
        "FRONTEND_DIST_DIR",
        getattr(settings, "ROOT_DIR", settings.BASE_DIR.parent) / "frontend" / "dist",
    )
    index_file = frontend_dist / "index.html"
    if index_file.exists():
        return render(request, "index.html")
    return HttpResponse(
        """<!DOCTYPE html>
        <html>
        <head><title>Zomato Scraper - React Frontend</title></head>
        <body style="font-family: sans-serif; display:flex; align-items:center; justify-content:center; height:100vh; margin:0; background:#f8fafc;">
            <div style="background:white; padding:32px; border-radius:12px; box-shadow:0 4px 6px rgba(0,0,0,0.05); text-align:center; max-width:520px;">
                <h2 style="color:#e23744; margin-top:0;">Zomato Scraper - React Frontend</h2>
                <p style="color:#475569;">The production bundle (<code>frontend/dist/index.html</code>) is currently being generated.</p>
                <div style="margin-top:20px; padding:12px; background:#f1f5f9; border-radius:8px; font-family:monospace; font-size:13px; text-align:left;">
                    <b>Development Mode:</b><br>
                    cd frontend &amp;&amp; npm run dev<br>
                    Open: <a href="http://localhost:5173" style="color:#e23744;">http://localhost:5173</a><br><br>
                    <b>Production Mode:</b><br>
                    cd frontend &amp;&amp; npm run build
                </div>
            </div>
        </body>
        </html>""",
        content_type="text/html",
    )
