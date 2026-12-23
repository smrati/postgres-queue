from __future__ import annotations

import base64
import binascii
import hmac
import logging
from typing import Any

from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.routing import Route

from postgres_queue.admin_ui import DASHBOARD_HTML
from postgres_queue.config import Settings
from postgres_queue.db import Database
from postgres_queue.service.overview import OverviewSnapshot, fetch_overview

logger = logging.getLogger(__name__)

_JSON_HEADERS = {
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
}
_HTML_HEADERS = {
    "Cache-Control": "no-store",
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; "
        "connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
}


def _authorized(request: Request, settings: Settings) -> bool:
    header = request.headers.get("authorization")
    if not header:
        return False
    scheme, separator, encoded = header.partition(" ")
    if not separator or scheme.lower() != "basic" or not encoded:
        return False
    try:
        decoded = base64.b64decode(encoded, validate=True).decode("utf-8")
    except binascii.Error, UnicodeDecodeError:
        return False
    username, separator, password = decoded.partition(":")
    if not separator:
        return False
    user_ok = hmac.compare_digest(username.encode("utf-8"), b"admin")
    password_ok = hmac.compare_digest(
        password.encode("utf-8"), settings.admin_token.encode("utf-8")
    )
    return user_ok and password_ok


def _unauthorized() -> Response:
    return Response(
        "Authentication required.",
        status_code=401,
        media_type="text/plain",
        headers={
            "WWW-Authenticate": 'Basic realm="postgres-queue dashboard", charset="UTF-8"',
            "Cache-Control": "no-store",
        },
    )


def _serialize(snapshot: OverviewSnapshot, settings: Settings) -> dict[str, Any]:
    queues: list[dict[str, Any]] = []
    for queue in snapshot.queues:
        total = queue.available + queue.in_flight + queue.delayed
        queues.append(
            {
                "name": queue.name,
                "queue_url": settings.queue_url(queue.name),
                "counts": {
                    "available": queue.available,
                    "in_flight": queue.in_flight,
                    "delayed": queue.delayed,
                },
                "total": total,
                "oldest_available_age_seconds": queue.oldest_available_age_seconds,
                "visibility_timeout": queue.visibility_timeout,
                "max_receive_count": queue.max_receive_count,
                "redrive_target": queue.redrive_target,
                "dead_letter_sources": list(queue.dead_letter_sources),
            }
        )
    totals = {
        "queues": len(queues),
        "available": sum(queue["counts"]["available"] for queue in queues),
        "in_flight": sum(queue["counts"]["in_flight"] for queue in queues),
        "delayed": sum(queue["counts"]["delayed"] for queue in queues),
        "dead_letter_queues_with_messages": sum(
            1
            for queue in queues
            if queue["dead_letter_sources"] and queue["counts"]["available"] > 0
        ),
    }
    return {
        "generated_at": snapshot.generated_at.isoformat(),
        "totals": totals,
        "queues": queues,
    }


def admin_routes(admin_database: Database, settings: Settings) -> list[Route]:
    async def dashboard(request: Request) -> Response:
        if not _authorized(request, settings):
            return _unauthorized()
        return HTMLResponse(DASHBOARD_HTML, headers=_HTML_HEADERS)

    async def overview(request: Request) -> Response:
        if not _authorized(request, settings):
            return _unauthorized()
        try:
            snapshot = await fetch_overview(admin_database)
        except Exception:
            logger.warning("admin overview query failed")
            return JSONResponse(
                {"error": "overview unavailable"}, status_code=503, headers=_JSON_HEADERS
            )
        return JSONResponse(_serialize(snapshot, settings), headers=_JSON_HEADERS)

    return [
        Route("/admin", dashboard, methods=["GET"]),
        Route("/admin/api/overview", overview, methods=["GET"]),
    ]
