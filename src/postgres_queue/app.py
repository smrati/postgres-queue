from __future__ import annotations

import json
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from postgres_queue.admin import admin_routes
from postgres_queue.config import Settings, get_settings
from postgres_queue.db import Database
from postgres_queue.errors import InternalError, InvalidAction, SqsError
from postgres_queue.maintenance import Maintenance
from postgres_queue.notify import Notifier, SignalHub
from postgres_queue.protocol.dispatch import dispatch
from postgres_queue.protocol.sigv4 import verify_sigv4
from postgres_queue.service.queues import QueueService

logger = logging.getLogger(__name__)

AWS_JSON_CONTENT_TYPE = "application/x-amz-json-1.0"


def _json_response(payload: dict[str, Any], status_code: int = 200) -> Response:
    return Response(
        content=json.dumps(payload, separators=(",", ":")),
        status_code=status_code,
        media_type=AWS_JSON_CONTENT_TYPE,
        headers={"x-amzn-RequestId": str(uuid4())},
    )


def _error_response(error: SqsError) -> Response:
    return _json_response(
        {
            "__type": f"com.amazonaws.sqs#{error.code}",
            "message": error.message,
        },
        status_code=error.status_code,
    )


def create_app(
    settings: Settings | None = None,
    *,
    enable_background: bool = True,
) -> Starlette:
    app_settings = settings or get_settings()
    admin_database = (
        Database(app_settings, min_size=0, max_size=2) if app_settings.admin_enabled else None
    )

    @asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncIterator[None]:
        database = Database(app_settings)
        await database.open()
        if admin_database is not None:
            await admin_database.open()
        hub = SignalHub()
        service = QueueService(database, app_settings, hub)
        notifier = Notifier(app_settings.database_url, hub)
        maintenance = Maintenance(database, app_settings)
        app.state.database = database
        app.state.hub = hub
        app.state.service = service
        if enable_background:
            await notifier.start()
            await maintenance.start()
        try:
            yield
        finally:
            if enable_background:
                await maintenance.stop()
                await notifier.stop()
            if admin_database is not None:
                await admin_database.close()
            await database.close()

    async def healthz(_: Request) -> Response:
        return JSONResponse({"status": "ok"})

    async def readyz(request: Request) -> Response:
        database: Database = request.app.state.database
        healthy = await database.ping()
        return JSONResponse(
            {"status": "ready" if healthy else "unavailable"}, status_code=200 if healthy else 503
        )

    async def sqs_endpoint(request: Request) -> Response:
        started = time.monotonic()
        action = "unknown"
        status_code = 500
        try:
            content_length = request.headers.get("content-length")
            if content_length is not None:
                try:
                    declared_length = int(content_length)
                except ValueError:
                    declared_length = 0
                if declared_length > app_settings.max_request_bytes:
                    raise SqsError(
                        "InvalidParameterValue",
                        "The request body is too large.",
                        status_code=413,
                    )

            body = await request.body()
            if len(body) > app_settings.max_request_bytes:
                raise SqsError(
                    "InvalidParameterValue",
                    "The request body is too large.",
                    status_code=413,
                )

            access_key_id = verify_sigv4(
                method=request.method,
                path=request.url.path,
                query=request.url.query,
                headers=request.headers,
                body=body,
                settings=app_settings,
            )

            target = request.headers.get("x-amz-target", "")
            prefix = "AmazonSQS."
            if not target.startswith(prefix):
                raise InvalidAction(target or "<missing>")
            action = target.removeprefix(prefix)
            try:
                payload = json.loads(body) if body.strip() else {}
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise SqsError(
                    "SerializationException", "The request body is not valid JSON."
                ) from exc
            if not isinstance(payload, dict):
                raise SqsError("SerializationException", "The request body must be a JSON object.")

            result = await dispatch(
                action,
                payload,
                service=request.app.state.service,
                settings=app_settings,
                access_key_id=access_key_id,
            )
            response = _json_response(result)
            status_code = response.status_code
            return response
        except SqsError as error:
            response = _error_response(error)
            status_code = response.status_code
            return response
        except Exception:
            logger.exception("unhandled error during SQS action %s", action)
            response = _error_response(InternalError())
            status_code = response.status_code
            return response
        finally:
            logger.info(
                "sqs_request action=%s status=%s duration_ms=%.2f",
                action,
                status_code,
                (time.monotonic() - started) * 1000,
            )

    routes: list[Route] = [
        Route("/", sqs_endpoint, methods=["POST"]),
        Route("/healthz", healthz, methods=["GET"]),
        Route("/readyz", readyz, methods=["GET"]),
    ]
    if admin_database is not None:
        routes.extend(admin_routes(admin_database, app_settings))

    return Starlette(routes=routes, lifespan=lifespan)
