"""Pure ASGI middlewares for auth enforcement, cache revalidation, and access logging.

Using pure ASGI middleware (instead of Starlette's `BaseHTTPMiddleware`) passes
the ASGI `receive` callable straight through untouched to route handlers. This
eliminates `BaseHTTPMiddleware`'s stacked `_CachedRequest` / `anyio` stream
deadlocks on large streaming uploads (`request.stream()`) and long-lived SSE.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from typing import Any

from fastapi.responses import JSONResponse
from starlette.datastructures import Headers, MutableHeaders, QueryParams
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.config import AppConstants
from app.logging_config import format_http_access_log, is_quiet_access_path
from app.services.auth_service import AuthService

http_logger = logging.getLogger(AppConstants.HTTP_LOGGER_NAME)


class LocalAuthASGIMiddleware:
    """Resolve current user and enforce local session cookies / API keys without touching `receive`."""

    def __init__(self, app: ASGIApp, *, auth_service: AuthService) -> None:
        self.app = app
        self._auth_service = auth_service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        raw_path = str(scope.get("path", ""))
        if raw_path.startswith(AppConstants.STATIC_ROUTE_PREFIX) or raw_path in (
            "/",
            "/api/health",
        ):
            await self.app(scope, receive, send)
            return

        state: dict[str, Any] = scope.setdefault("state", {})
        auth_mode = await asyncio.to_thread(self._auth_service.get_auth_mode)
        if auth_mode != AppConstants.AUTH_MODE_LOCAL:
            state["current_user"] = await asyncio.to_thread(
                self._auth_service.get_anonymous_user
            )
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        # 1. Check API Key header (X-API-Key or Authorization: Bearer <key>)
        api_key = headers.get(AppConstants.AUTH_API_KEY_HEADER)
        if not api_key:
            auth_hdr = headers.get("authorization", "")
            if auth_hdr.lower().startswith(AppConstants.AUTH_BEARER_PREFIX):
                api_key = auth_hdr[len(AppConstants.AUTH_BEARER_PREFIX) :].strip()

        if api_key:
            resolved_key_user = await asyncio.to_thread(
                self._auth_service.resolve_api_key_user, api_key
            )
            if resolved_key_user is not None:
                state["current_user"] = resolved_key_user
                await self.app(scope, receive, send)
                return
            response = JSONResponse(
                status_code=AppConstants.HTTP_UNAUTHORIZED,
                content={"detail": "Invalid or revoked API key"},
            )
            await response(scope, receive, send)
            return

        # 2. Check Local Cookie Session (parses Cookie header from scope only; never touches receive)
        cookie_token = Request(scope).cookies.get(AppConstants.AUTH_SESSION_COOKIE_NAME)
        resolved_user = await asyncio.to_thread(
            self._auth_service.resolve_session_user, cookie_token
        )
        state["current_user"] = resolved_user

        if raw_path in AppConstants.AUTH_PUBLIC_PATHS or resolved_user is not None:
            await self.app(scope, receive, send)
            return

        response = JSONResponse(
            status_code=AppConstants.HTTP_UNAUTHORIZED,
            content={"detail": "Authentication required"},
        )
        await response(scope, receive, send)


class ObservabilityAndCacheASGIMiddleware:
    """Emit PII-free HTTP access logs and revalidate static bundles without touching `receive`."""

    def __init__(self, app: ASGIApp, *, job_broker: Any) -> None:
        self.app = app
        self._job_broker = job_broker

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        req_id = uuid.uuid4().hex[: AppConstants.LOG_REQUEST_ID_LENGTH]
        raw_path = str(scope.get("path", ""))
        method = str(scope.get("method", "GET"))
        query_keys = QueryParams(scope.get("query_string", b"")).keys()
        started = time.perf_counter()
        status_code = 500
        needs_no_cache = raw_path == "/" or any(
            raw_path.startswith(prefix)
            for prefix in AppConstants.STATIC_REVALIDATE_PREFIXES
        )

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                if needs_no_cache:
                    mutable_headers = MutableHeaders(scope=message)
                    mutable_headers[AppConstants.CACHE_CONTROL_HEADER] = (
                        AppConstants.CACHE_CONTROL_NO_CACHE
                    )
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        except Exception as exc:
            duration_ms = (time.perf_counter() - started) * 1000.0
            route_obj = scope.get("route")
            route_label = getattr(route_obj, "path", None) or (
                "/static/*"
                if raw_path.startswith(AppConstants.STATIC_ROUTE_PREFIX)
                else raw_path
            )
            http_logger.error(
                format_http_access_log(
                    request_id=req_id,
                    method=method,
                    route=route_label,
                    status_code=500,
                    duration_ms=duration_ms,
                    query_keys=query_keys,
                    sse_clients=self._job_broker.subscriber_count,
                    error_type=type(exc).__name__,
                )
            )
            raise

        duration_ms = (time.perf_counter() - started) * 1000.0
        route_obj = scope.get("route")
        route_label = getattr(route_obj, "path", None) or (
            "/static/*"
            if raw_path.startswith(AppConstants.STATIC_ROUTE_PREFIX)
            else raw_path
        )
        msg = format_http_access_log(
            request_id=req_id,
            method=method,
            route=route_label,
            status_code=status_code,
            duration_ms=duration_ms,
            query_keys=query_keys,
            sse_clients=self._job_broker.subscriber_count,
        )
        if status_code >= 500:
            http_logger.error(msg)
        elif (
            duration_ms >= AppConstants.LOG_SLOW_REQUEST_MS or status_code >= 400
        ):
            http_logger.warning(msg)
        elif is_quiet_access_path(raw_path):
            http_logger.debug(msg)
        else:
            http_logger.info(msg)
